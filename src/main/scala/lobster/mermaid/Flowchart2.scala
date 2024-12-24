package lobster.mermaid

import cats.Show
import cats.syntax.all.*
import lobster.*

import scala.util.chaining.scalaUtilChainingOps

object Flowchart2 {

  def apply(desc: RemoteDesc): String =
    val state        = run(empty, desc)
    val allNodes     = (empty.maxId.i to state.maxId.i)
      .map(Id.apply)
      .map(state.node)
      .collect { case Some(desc) =>
        state.render(desc)
      }
    val allRelations = state.relations.map { case (x, y, render) => render(x, y) }
    val all          = (allNodes ++ allRelations).mkString("\n")
    s"""flowchart TD
       |$all""".stripMargin

  private type Render         = Id => String
  private type RenderRelation = (RemoteDesc, RemoteDesc) => String
  private type Relation       = (RemoteDesc, RemoteDesc, RenderRelation)
  private case class State(nodes: Map[RemoteDesc, (Id, Render)], relations: List[Relation], maxId: Id):
    def define(desc: RemoteDesc, render: Id => String): State =
      if nodes.contains(desc) then this else this.copy(nodes = nodes + (desc -> (maxId, render)), maxId = maxId.next)
    def addRelation(rel: Relation): State                     = this.copy(relations = relations :+ rel)
    def render(desc: RemoteDesc): String                      =
      val (id, render) = nodes(desc)
      render(id)
    def id(desc: RemoteDesc): Id                              = nodes(desc)._1
    def node(id: Id): Option[RemoteDesc]                      = nodes.collectFirst { case (desc, (nodeId, _)) if nodeId == id => desc }

  private val empty = State(Map.empty, List.empty, Id(1))

  private def run(state: State, desc: RemoteDesc): State = {
    desc match
      case RemoteDesc.Endpoint(uri, _) =>
        val url          = """(https?://)?(.*)""".r
        val formattedUri = uri match
          case url(_, rest) => rest
          case _            => uri
        val label        = s"[🌏 $formattedUri]"
        def repr(id: Id) = s"${id.show}$label"
        state.define(desc, repr)

      case RemoteDesc.CircuitBreaker(childDesc, _, _, _, _) =>
        val label        = "[Circuit Breaker]"
        def render(childState: State)(id: Id) = s"""subgraph ${id.show}$label
                    |  ${childState.id(childDesc).show}
                    |end""".stripMargin
        run(state, childDesc)
          .pipe(state => state.define(desc, render(state)))

      case RemoteDesc.LoadBalancer(remotes) =>
        val label                                                    = "[Load Balancer]"
        def childRepr(state: State, child: (RemoteDesc, Int)): State =
          val childState                     = run(state, child._1)
          val renderRelation: RenderRelation = (x, y) => s"${childState.id(x).show} <--${child._2}--> ${childState.id(y).show}"
          childState.addRelation((desc, child._1, renderRelation))
        def render(id: Id)                                           = s"${id.show}$label"

        remotes.foldLeft(state.define(desc, render))(childRepr)

      case RemoteDesc.MapRequest(childDesc, _) =>
        val label                                   = "[💱]"
        def render(id: Id)       = s"${id.show}$label"
        def renderRel(state: State)(x: RemoteDesc, y: RemoteDesc) = s"${state.id(x).show} --Request ➡ Request--> ${state.id(y).show}"
        run(state, childDesc)
          .pipe(_.define(desc, render))
          .pipe(state => state.addRelation((desc, childDesc, renderRel(state))))

      case RemoteDesc.MapResponse(childDesc, _) =>
        val label                                   = "[💱]"
        def render(id: Id)       = s"${id.show}$label"
        def renderRel(state: State)(x: RemoteDesc, y: RemoteDesc) = s"${state.id(x).show} --Response ➡ Response--> ${state.id(y).show}"
        run(state, childDesc)
          .pipe(_.define(desc, render))
          .pipe(state => state.addRelation((desc, childDesc, renderRel(state))))


      case RemoteDesc.Tracer(childDesc) =>
        val label        = "[🔍]"
        def repr(childState: State)(id: Id) =
          s"""subgraph ${id.show}$label
             |  ${childState.id(childDesc).show}
             |end""".stripMargin
        run(state, childDesc)
          .pipe(state => state.define(desc, repr(state)))

      case RemoteDesc.FallBack(primaryDesc, fallbackDesc) =>
        val label = "[Fallback]"

        def childRel(state: State, child: RemoteDesc, relLabel: String): State =
          def relRender: RenderRelation = (x, y) => s"${state.id(x).show} <--$relLabel--> ${state.id(y).show}"
          state.addRelation(desc, child, relRender)

        state
          .define(desc, id => s"${id.show}$label")
          .pipe(run(_, primaryDesc))
          .pipe(run(_, fallbackDesc))
          .pipe(childRel(_, primaryDesc, "Primary ✅"))
          .pipe(childRel(_, fallbackDesc, "Fallback ⚠"))

      case RemoteDesc.Switch(childrenDesc, defaultDesc) =>
        val label                                                            = "[Method Switch 🔀]"
        def childRel(state: State, child: RemoteDesc, method: String): State =
          def renderRelation(state: State)(x: RemoteDesc, y: RemoteDesc) = s"${state.id(x).show} <--$method()--> ${state.id(y).show}"
          run(state, child).pipe(state => state.addRelation(desc, child, renderRelation(state)))
        state
          .define(desc, id => s"${id.show}$label")
          .pipe(state => childrenDesc.foldLeft(state)((state, child) => childRel(state, child._2, child._1)))
          .pipe(childRel(_, defaultDesc, "Default"))

  }

  private case class Id(i: Int):
    def next: Id = Id(i + 1)

  private given Show[Id] = (t: Id) => s"id${t.i}"

}
