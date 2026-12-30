// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.mermaid

import cats.Show
import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.desc.*
import scala.annotation.tailrec

object Flowchart {
  private case class State(remote: Remote, status: Boolean, children: Map[String, State])

  private def getStateFromRemote(remote: Remote): IO[State] =
    for
      health   <- remote.healthCheck.get
      children <- remote.dependencies.toList
        .traverse { case (key, childRemote) =>
          getStateFromRemote(childRemote).map(key -> _)
        }
        .map(_.toMap)
    yield State(remote, health, children)

  def applyIO(remote: Remote): IO[String] =
    for
      state <- getStateFromRemote(remote)
      ctx   <- runState(state)(RemoteContext.empty)
    yield translateToMermaidChart(ctx)

  private def translateToMermaidChart(ctx: RemoteContext): String =
    val allNodes = (RemoteContext.empty.maxId.i to ctx.maxId.i)
      .map(Id.apply)
      .map(ctx.node)
      .collect { case Some(remote) =>
        ctx.render(remote)
      }
    val allRelations = ctx.relations.map { case (x, y, render) => render(x, y) }
    val all          = (allNodes ++ allRelations).mkString("\n")
    s"""flowchart LR
       |$all""".stripMargin

  @tailrec
  private def getEffectiveRemote(state: State): IO[Remote] =
    state.remote match
      case _: remotes.Instrumented =>
        getEffectiveRemote(state.children.values.head)
      case _ =>
        state.remote.pure

  @tailrec
  private def runState(state: State, instrumentedName: Option[String] = None): RemoteContext => IO[RemoteContext] =
    state.remote match
      case instrumented: remotes.Instrumented =>
        runState(state.children.values.head, Some(instrumented.name))

      case _ =>
        createNode(state, instrumentedName)

  private def createNode(state: State, instrumentedName: Option[String]): RemoteContext => IO[RemoteContext] = ctx =>
    if ctx.nodes.contains(state.remote) then ctx.pure
    else
      val statusIcon = if state.status then "💚" else "💔"
      val baseName   = extractRemoteName(state.remote)
      val remoteName = instrumentedName.map(name => s"$baseName $name").getOrElse(baseName)

      val nodeRender = node(s"$remoteName $statusIcon")

      val ctxWithNode = RemoteContext.define(state.remote, nodeRender)(ctx)

      state.children.foldLeft(IO(ctxWithNode)) { case (currentCtxIO, (label, childState)) =>
        for
          currentCtx    <- currentCtxIO
          ctxAfterChild <- runState(childState)(currentCtx)
          targetRemote  <- getEffectiveRemote(childState)
        yield RemoteContext.addRelation(state.remote, targetRemote, label)(ctxAfterChild)
      }

  private type RenderRelationState = (Remote, Remote) => String
  private type RelationState       = (Remote, Remote, RenderRelationState)
  private case class RemoteContext(nodes: Map[Remote, (Id, Render)], relations: Set[RelationState], maxId: Id):
    private def define(remote: Remote, render: Id => String): RemoteContext =
      if nodes.contains(remote) then this
      else this.copy(nodes = nodes + (remote -> (maxId, render)), maxId = maxId.next)
    private def addRelation(rel: RelationState): RemoteContext = this.copy(relations = relations + rel)
    def render(remote: Remote): String                         =
      val (id, render) = nodes(remote)
      render(id)
    private def id(remote: Remote): Id = nodes(remote)._1
    def node(id: Id): Option[Remote]   = nodes.collectFirst { case (remote, (nodeId, _)) if nodeId == id => remote }

  private object RemoteContext:
    val empty: RemoteContext = RemoteContext(Map.empty, Set.empty, Id(1))

    def define(remote: Remote, render: Render): RemoteContext => RemoteContext =
      ctx => ctx.define(remote, render)

    def addRelation(from: Remote, to: Remote, label: String): RemoteContext => RemoteContext =
      ctx => ctx.addRelation(from, to, (a, b) => s"${ctx.id(a).show} --${escapeLabel(label)}--> ${ctx.id(b).show}")

  private def extractRemoteName(remote: Remote): String =
    remote match
      case _: remotes.HttpRemote       => "🌏"
      case _: remotes.LoadBalancer     => "⚖️ Load Balancer"
      case _: remotes.Fallback         => "🪂 Fallback"
      case _: remotes.Failover         => "🔁 Jrpc Failover"
      case _: remotes.MethodSwitch     => "🔀 Method Switch"
      case _: remotes.QueryParamSwitch => "🔀 QueryParam Switch"
      case _: remotes.ParamSwitch      => "🔀 Param Switch"
      case _: remotes.Rewrite          => "📝 Rewrite"
      case remotes.Deny                => "⛔ Deny"
      case _: remotes.MethodFilter     => "🚧 Method Filter"
      case _: remotes.OutlierDetection => "🛡️ Outlier Detection"
      case _: remotes.Store            => "🗄️ Store"
      case _                           => ""

  def apply(desc: RemoteDesc): String =
    val state    = run(desc)(Context.empty)
    val allNodes = (Context.empty.maxId.i to state.maxId.i)
      .map(Id.apply)
      .map(state.node)
      .collect { case Some(desc) =>
        state.render(desc)
      }
    val allRelations = state.relations.map { case (x, y, render) => render(x, y) }
    val all          = (allNodes ++ allRelations).mkString("\n")
    s"""flowchart LR
       |$all""".stripMargin

  private type Render         = Id => String
  private type RenderRelation = (RemoteDesc, RemoteDesc) => String
  private type Relation       = (RemoteDesc, RemoteDesc, RenderRelation)
  private case class Context(nodes: Map[RemoteDesc, (Id, Render)], relations: Set[Relation], maxId: Id):
    def define(desc: RemoteDesc, render: Id => String): Context =
      if nodes.contains(desc) then this else this.copy(nodes = nodes + (desc -> (maxId, render)), maxId = maxId.next)
    def addRelation(rel: Relation): Context = this.copy(relations = relations + rel)
    def render(desc: RemoteDesc): String    =
      val (id, render) = nodes(desc)
      render(id)
    def id(desc: RemoteDesc): Id         = nodes(desc)._1
    def node(id: Id): Option[RemoteDesc] = nodes.collectFirst { case (desc, (nodeId, _)) if nodeId == id => desc }

  private object Context:
    val empty = Context(Map.empty, Set.empty, Id(1))

    def define(desc: RemoteDesc, render: Render): Context => Context =
      state => state.define(desc, render)

    // This method is not used anymore, but I keep it in case of we need to draw subgraphs
    def defineSubgraph(desc: RemoteDesc, label: String, child: RemoteDesc): Context => Context =
      state => state.define(desc, subgraph(state, label, child))

    def addRelation(from: RemoteDesc, to: RemoteDesc, label: String): Context => Context =
      state => state.addRelation(from, to, -->(state, label))

  private def run(desc: RemoteDesc): Context => Context = {
    def namedNode(label: String): Render = node(s"$label ${desc.name}")

    desc match
      case remote: RemoteDesc.Ref => // token impl, as we want to interpret a Remote and not a Ref
        val label = escapeNodeLabel(s"Ref: ${remote.name}")
        Context.define(desc, id => s"${id.show}[[$label]]")

      case _: RemoteDesc.HttpEndpoint => Context.define(desc, namedNode("🌏"))
      case _: RemoteDesc.WsEndpoint   => Context.define(desc, namedNode("🔌"))

      case RemoteDesc.LoadBalancer(_, strategy) =>
        strategy match
          case LoadBalancerStrategyDesc.WeightedRoundRobin(remotes) =>
            val label        = "Load Balancer ⚖️"
            val sumOfWeights = remotes.map(_._2).sum.toDouble
            remotes.foldLeft(Context.define(desc, namedNode(label))) {
              case (previous, WeightedRemote(branch, weight)) =>
                previous
                  .andThen(run(branch))
                  .andThen(Context.addRelation(desc, branch, s"${(weight / sumOfWeights) * 100}%"))
            }
          case LoadBalancerStrategyDesc.PeakEwma(remotes, decay, _, _) =>
            val label = s"Load Balancer ⚖️ (PeakEwma decay=$decay)"
            remotes.zipWithIndex.foldLeft(Context.define(desc, namedNode(label))) { case (previous, (branch, idx)) =>
              previous
                .andThen(run(branch))
                .andThen(Context.addRelation(desc, branch, s"Peer ${idx + 1}"))
            }

      case RemoteDesc.FallBack(_, primaryDesc, fallbackDesc) =>
        Context
          .define(desc, namedNode("Fallback 🪂"))
          .andThen(run(primaryDesc))
          .andThen(Context.addRelation(desc, primaryDesc, "Primary ✅"))
          .andThen(run(fallbackDesc))
          .andThen(Context.addRelation(desc, fallbackDesc, "Fallback ⚠"))

      case RemoteDesc.Failover(_, primaryDesc, secondaryDesc, _, _, _) =>
        Context
          .define(desc, namedNode("JrpcFailover 🔁"))
          .andThen(run(primaryDesc))
          .andThen(Context.addRelation(desc, primaryDesc, "Primary ✅"))
          .andThen(run(secondaryDesc))
          .andThen(Context.addRelation(desc, secondaryDesc, "Secondary ⚠"))

      case RemoteDesc.Switch(_, childrenDesc, defaultDesc, _, _) =>
        childrenDesc
          .foldLeft(Context.define(desc, namedNode("Method Switch 🔀"))) {
            case (previous, SwitchBranch(method, branch)) =>
              previous.andThen(run(branch)).andThen(Context.addRelation(desc, branch, s"${method.value}()"))
          }
          .andThen(run(defaultDesc))
          .andThen(Context.addRelation(desc, defaultDesc, "Default()"))

      case RemoteDesc.QueryParamSwitch(_, key, branches, defaultDesc, _) =>
        branches
          .foldLeft(Context.define(desc, namedNode("QueryParam Switch 🔀"))) {
            case (previous, QueryParamBranch(value, branch)) =>
              previous.andThen(run(branch)).andThen(Context.addRelation(desc, branch, s"$key=$value"))
          }
          .andThen(run(defaultDesc))
          .andThen(Context.addRelation(desc, defaultDesc, "Default"))

      case RemoteDesc.ParamSwitch(_, path, branches, defaultDesc, _) =>
        branches
          .foldLeft(Context.define(desc, namedNode("Param Switch 🔀"))) { case (previous, ParamBranch(value, branch)) =>
            previous.andThen(run(branch)).andThen(Context.addRelation(desc, branch, s"$path=$value"))
          }
          .andThen(run(defaultDesc))
          .andThen(Context.addRelation(desc, defaultDesc, "Default"))

      case _: RemoteDesc.Deny =>
        Context.define(desc, namedNode("Deny ⛔"))

      case RemoteDesc.MethodFilter(_, childDesc, mode, methods) =>
        run(childDesc)
          .andThen(Context.define(desc, namedNode(s"Method Filter 🚧 ($mode)")))
          .andThen(Context.addRelation(desc, childDesc, methods.mkString(" | ")))

      // TODO: more context on the rewrite (esp. the mapping)
      case RemoteDesc.Rewrite(_, childDesc, mapping) =>
        run(childDesc)
          .andThen(Context.define(desc, namedNode("Rewrite 📝")))
          .andThen(
            Context
              .addRelation(desc, childDesc, mapping.map((from, to) => s"${from.value} = ${to.value}").mkString(", "))
          )

      case RemoteDesc.Instrumented(childDesc, name) =>
        run(childDesc)
          .andThen(Context.define(desc, node(s"Instrumented 📊 ($name)")))
          .andThen(Context.addRelation(desc, childDesc, "instruments"))

      case RemoteDesc.Cache(childDesc, ttl, _, store) =>
        run(childDesc)
          .andThen(Context.define(desc, namedNode(s"Cache 🗄️ (ttl=$ttl)")))
          .andThen(Context.addRelation(desc, childDesc, "caches"))
          .andThen(run(store))
          .andThen(Context.addRelation(desc, store, "stores in"))

      case RemoteDesc.Store(_, StoreStrategyDesc.Memory(maxBytes)) =>
        Context.define(desc, namedNode(s"Store 🧠 (Memory, $maxBytes bytes)"))
      case RemoteDesc.Store(_, _: StoreStrategyDesc.Postgresql) =>
        Context.define(desc, namedNode("Store 🗄️ (Postgresql)"))

      case RemoteDesc.Backpressure(childDesc, strategy, _) =>
        val label = strategy match
          case BackpressureStrategyDesc.TokenBucket(capacity, refresh) =>
            s"Backpressure 🚦 (TokenBucket $capacity / ${refresh.interval})"
        run(childDesc)
          .andThen(Context.define(desc, namedNode(label)))
          .andThen(Context.addRelation(desc, childDesc, "guards"))

      case RemoteDesc.OutlierDetection(_, childDesc, consecutiveFailures, baseEjectionTime, _, _, _) =>
        run(childDesc)
          .andThen(Context.define(desc, namedNode(s"OutlierDetection 🛡️ ($consecutiveFailures / $baseEjectionTime)")))
          .andThen(Context.addRelation(desc, childDesc, "guards"))

  }

  private def node(label: String): Render = id => s"${id.show}[${escapeNodeLabel(label)}]"

  private def subgraph(state: Context, label: String, child: RemoteDesc): Render =
    id => s"""subgraph ${node(label)(id)}
             |  ${state.id(child).show}
             |end""".stripMargin

  private val mermaidUnsafeLabelChars = Set('"', '|', '\n', '\r', '<', '>', '[', ']')
  private val mermaidUnsafeNodeChars  = mermaidUnsafeLabelChars ++ Set('(', ')')

  private def escapeNodeLabel(label: String): String = escapeLabel(label, mermaidUnsafeNodeChars)

  private def escapeLabel(label: String, unsafeChars: Set[Char] = mermaidUnsafeLabelChars): String =
    val needsQuoting =
      label.exists(unsafeChars.contains) ||
        label.contains("--") ||
        label.contains("==") ||
        label.contains("-.")
    if !needsQuoting then label
    else
      val escaped = label
        .replace("\r", " ")
        .replace("\n", " ")
        .replace("\"", "&quot;")
      s""""$escaped""""

  private def -->(state: Context, label: String)(x: RemoteDesc, y: RemoteDesc): String =
    s"${state.id(x).show} --${escapeLabel(label)}--> ${state.id(y).show}"

  private case class Id(i: Int):
    def next: Id = Id(i + 1)

  private given Show[Id] = (t: Id) => s"id${t.i}"

}
