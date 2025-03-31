package lobster.mermaid

import cats.Show
import cats.syntax.all.*
import lobster.*
import scala.util.chaining.scalaUtilChainingOps

object Flowchart {

  def apply(desc: RemoteDesc): String =
    val state = run(empty, desc)
    val allNodes = (empty.maxId.i to state.maxId.i)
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
  private case class State(nodes: Map[RemoteDesc, (Id, Render)], relations: Set[Relation], maxId: Id):
    def define(desc: RemoteDesc, render: Id => String): State =
      if nodes.contains(desc) then this else this.copy(nodes = nodes + (desc -> (maxId, render)), maxId = maxId.next)
    def addRelation(rel: Relation): State = this.copy(relations = relations + rel)
    def render(desc: RemoteDesc): String =
      val (id, render) = nodes(desc)
      render(id)
    def id(desc: RemoteDesc): Id         = nodes(desc)._1
    def node(id: Id): Option[RemoteDesc] = nodes.collectFirst { case (desc, (nodeId, _)) if nodeId == id => desc }

  private val empty = State(Map.empty, Set.empty, Id(1))

  private def run(state: State, desc: RemoteDesc): State = {
    desc match
      case RemoteDesc.Endpoint(uri, _) =>
        val url = """(https?://)?(.*)""".r
        val formattedUri = uri match
          case url(_, rest) => rest
          case _            => uri
        val label        = s"[🌏 $formattedUri]"
        def repr(id: Id) = s"${id.show}$label"
        state.define(desc, repr)

      case RemoteDesc.CircuitBreaker(childDesc, _, _, _, _) =>
        val label = "Circuit Breaker 🔓"
        run(state, childDesc)
          .pipe(state => state.define(desc, subgraph(state, _, label, childDesc)))

      case desc: RemoteDesc.HealthCheck =>
        val label = "Circuit Breaker 🔓"
        run(state, desc.remote)
          .pipe(state => state.define(desc, subgraph(state, _, label, desc.remote)))

      case RemoteDesc.LoadBalancer(remotes) =>
        val label = "Load Balancer ⚖️"
        def childRepr(state: State, child: (RemoteDesc, Int)): State =
          run(state, child._1)
            .pipe(state => state.addRelation((desc, child._1, -->(state, child._2.toString))))
        remotes.foldLeft(state.define(desc, node(label)))(childRepr)

      case RemoteDesc.MapRequest(childDesc, _) =>
        val label = "Map Request 💱"
        run(state, childDesc)
          .pipe(_.define(desc, node(label)))
          .pipe(state => state.addRelation((desc, childDesc, -->(state, "Request ➡ Request"))))

      case RemoteDesc.MapResponse(childDesc, _) =>
        val label = "Map Response 💱"
        run(state, childDesc)
          .pipe(_.define(desc, node(label)))
          .pipe(state => state.addRelation((desc, childDesc, -->(state, "Response ➡ Response"))))

      case RemoteDesc.Tracer(childDesc) =>
        val label = "🔍"
        run(state, childDesc).pipe(state => state.define(desc, subgraph(state, _, label, childDesc)))

      case RemoteDesc.FallBack(primaryDesc, fallbackDesc) =>
        val label = "Fallback 🪂"
        def childRel(state: State, child: RemoteDesc, relLabel: String): State =
          run(state, child).pipe(state => state.addRelation(desc, child, -->(state, relLabel)))

        state
          .define(desc, node(label))
          .pipe(childRel(_, primaryDesc, "Primary ✅"))
          .pipe(childRel(_, fallbackDesc, "Fallback ⚠"))

      case RemoteDesc.JrpcFailover(primaryDesc, secondaryDesc, _) =>
        val label = "JrpcFailover 🔁"
        def childRel(state: State, child: RemoteDesc, relLabel: String): State =
          run(state, child).pipe(state => state.addRelation(desc, child, -->(state, relLabel)))

        state
          .define(desc, node(label))
          .pipe(childRel(_, primaryDesc, "Primary ✅"))
          .pipe(childRel(_, secondaryDesc, "Secondary ⚠"))

      case RemoteDesc.Switch(childrenDesc, defaultDesc) =>
        val label = "Method Switch 🔀"
        def childRel(state: State, child: RemoteDesc, method: String): State =
          run(state, child).pipe(state => state.addRelation(desc, child, -->(state, s"$method()")))
        state
          .define(desc, node(label))
          .pipe(state => childrenDesc.foldLeft(state)((state, child) => childRel(state, child._2, child._1)))
          .pipe(childRel(_, defaultDesc, "Default"))

  }

  private def node(label: String)(id: Id) = s"${id.show}[$label]"

  private def subgraph(state: State, id: Id, label: String, child: RemoteDesc) =
    s"""subgraph ${node(label)(id)}
       |  ${state.id(child).show}
       |end""".stripMargin

  private def -->(state: State, label: String)(x: RemoteDesc, y: RemoteDesc) =
    s"${state.id(x).show} --$label--> ${state.id(y).show}"

  private case class Id(i: Int):
    def next: Id = Id(i + 1)

  private given Show[Id] = (t: Id) => s"id${t.i}"

}
