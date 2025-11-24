package lobster.mermaid

import cats.Show
import cats.syntax.all.*
import lobster.*
import lobster.desc.*

object Flowchart {

  def apply(desc: FlatRemoteDesc): String =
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
  private type RenderRelation = (FlatRemoteDesc, FlatRemoteDesc) => String
  private type Relation       = (FlatRemoteDesc, FlatRemoteDesc, RenderRelation)
  private case class Context(nodes: Map[FlatRemoteDesc, (Id, Render)], relations: Set[Relation], maxId: Id):
    def define(desc: FlatRemoteDesc, render: Id => String): Context =
      if nodes.contains(desc) then this else this.copy(nodes = nodes + (desc -> (maxId, render)), maxId = maxId.next)
    def addRelation(rel: Relation): Context  = this.copy(relations = relations + rel)
    def render(desc: FlatRemoteDesc): String =
      val (id, render) = nodes(desc)
      render(id)
    def id(desc: FlatRemoteDesc): Id         = nodes(desc)._1
    def node(id: Id): Option[FlatRemoteDesc] = nodes.collectFirst { case (desc, (nodeId, _)) if nodeId == id => desc }

  private object Context:
    val empty = Context(Map.empty, Set.empty, Id(1))

    def define(desc: FlatRemoteDesc, render: Render): Context => Context =
      state => state.define(desc, render)

    // This method is not used anymore, but I keep it in case of we need to draw subgraphs
    def defineSubgraph(desc: FlatRemoteDesc, label: String, child: FlatRemoteDesc): Context => Context =
      state => state.define(desc, subgraph(state, label, child))

    def addRelation(from: FlatRemoteDesc, to: FlatRemoteDesc, label: String): Context => Context =
      state => state.addRelation(from, to, -->(state, label))

  private def run(desc: FlatRemoteDesc): Context => Context = {
    desc match
      case remote: FlatRemoteDesc.Ref => // token impl, as we want to interpret a Remote and not a Ref
        Context.define(desc, id => s"${id.show}[[Ref: ${remote.name}]]")

      case remote: FlatRemoteDesc.Endpoint =>
        val label        = s"[🌏 ${remote.name}]"
        def repr(id: Id) = s"${id.show}$label"

        Context.define(desc, repr)

      case FlatRemoteDesc.LoadBalancer(remotes) =>
        val label = "Load Balancer ⚖️"
        remotes.foldLeft(Context.define(desc, node(label))) { case (previous, WeightedRemote(branch, weight)) =>
          previous.andThen(run(branch)).andThen(Context.addRelation(desc, branch, weight.toString))
        }

      case FlatRemoteDesc.FallBack(primaryDesc, fallbackDesc) =>
        Context
          .define(desc, node("Fallback 🪂"))
          .andThen(run(primaryDesc))
          .andThen(Context.addRelation(desc, primaryDesc, "Primary ✅"))
          .andThen(run(fallbackDesc))
          .andThen(Context.addRelation(desc, fallbackDesc, "Fallback ⚠"))

      case FlatRemoteDesc.Failover(primaryDesc, secondaryDesc, _) =>
        Context
          .define(desc, node("JrpcFailover 🔁"))
          .andThen(run(primaryDesc))
          .andThen(Context.addRelation(desc, primaryDesc, "Primary ✅"))
          .andThen(run(secondaryDesc))
          .andThen(Context.addRelation(desc, secondaryDesc, "Secondary ⚠"))

      case FlatRemoteDesc.Failover2(primaryDesc, secondaryDesc, _) =>
        Context
          .define(desc, node("JrpcFailover 🔁"))
          .andThen(run(primaryDesc))
          .andThen(Context.addRelation(desc, primaryDesc, "Primary ✅"))
          .andThen(run(secondaryDesc))
          .andThen(Context.addRelation(desc, secondaryDesc, "Secondary ⚠"))

      case FlatRemoteDesc.Switch(childrenDesc, defaultDesc, _) =>
        childrenDesc
          .foldLeft(Context.define(desc, node("Method Switch 🔀"))) { case (previous, SwitchBranch(method, branch)) =>
            previous.andThen(run(branch)).andThen(Context.addRelation(desc, branch, method + "()"))
          }
          .andThen(run(defaultDesc))
          .andThen(Context.addRelation(desc, defaultDesc, "Default()"))

      // TODO: more context on the rewrite (esp. the mapping)
      case FlatRemoteDesc.Rewrite(childDesc, mapping) =>
        run(childDesc)
          .andThen(Context.define(desc, node("Rewrite 📝")))
          .andThen(Context.addRelation(desc, childDesc, mapping.map((from, to) => s"$from = $to").mkString(", ")))

      case FlatRemoteDesc.Instrumented(childDesc, name) =>
        run(childDesc)
          .andThen(Context.define(desc, node(s"Instrumented 📊 ($name)")))
          .andThen(Context.addRelation(desc, childDesc, "instruments"))

  }

  private def node(label: String): Render = id => s"${id.show}[$label]"

  private def subgraph(state: Context, label: String, child: FlatRemoteDesc): Render =
    id => s"""subgraph ${node(label)(id)}
             |  ${state.id(child).show}
             |end""".stripMargin

  private def -->(state: Context, label: String)(x: FlatRemoteDesc, y: FlatRemoteDesc) =
    s"${state.id(x).show} --$label--> ${state.id(y).show}"

  private case class Id(i: Int):
    def next: Id = Id(i + 1)

  private given Show[Id] = (t: Id) => s"id${t.i}"

}
