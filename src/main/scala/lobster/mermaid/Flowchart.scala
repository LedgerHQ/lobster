package lobster.mermaid

import cats.Show
import cats.syntax.all.*
import lobster.*

object Flowchart {

  def apply(desc: RemoteDesc): String =
    val state = run(desc)(State.empty)
    val allNodes = (State.empty.maxId.i to state.maxId.i)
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

  private object State:
    val empty = State(Map.empty, Set.empty, Id(1))

    def define(desc: RemoteDesc, render: Render): State => State =
      state => state.define(desc, render)

    def defineSubgraph(desc: RemoteDesc, label: String, child: RemoteDesc): State => State =
      state => state.define(desc, subgraph(state, label, child))

    def addRelation(from: RemoteDesc, to: RemoteDesc, label: String): State => State =
      state => state.addRelation(from, to, -->(state, label))

  private def run(desc: RemoteDesc): State => State = {
    desc match
      case RemoteDesc.Endpoint(uri, _) =>
        val url = """(https?://)?(.*)""".r
        val formattedUri = uri match
          case url(_, rest) => rest
          case _            => uri
        val label        = s"[🌏 $formattedUri]"
        def repr(id: Id) = s"${id.show}$label"

        State.define(desc, repr)

      case RemoteDesc.CircuitBreaker(childDesc, _, _, _, _) =>
        val label = "Circuit Breaker 🔓"
        run(childDesc) andThen State.defineSubgraph(desc, label, childDesc)

      case desc: RemoteDesc.HealthCheck =>
        val label = "Health Check 🩺"
        run(desc.remote) andThen State.defineSubgraph(desc, label, desc.remote)

      case RemoteDesc.LoadBalancer(remotes) =>
        val label = "Load Balancer ⚖️"
        remotes.foldLeft(State.define(desc, node(label))) { case (previous, (branch, weight)) =>
          previous.andThen(run(branch)).andThen(State.addRelation(desc, branch, weight.toString))
        }

      case RemoteDesc.MapRequest(childDesc, _) =>
        val label = "Map Request 💱"
        run(childDesc)
          .andThen(State.define(desc, node(label)))
          .andThen(State.addRelation(desc, childDesc, "Request ➡ Request"))

      case RemoteDesc.MapResponse(childDesc, _) =>
        val label = "Map Response 💱"
        run(childDesc)
          .andThen(State.define(desc, node(label)))
          .andThen(State.addRelation(desc, childDesc, "Response ➡ Response"))

      case RemoteDesc.Tracer(childDesc) =>
        run(childDesc).andThen(State.defineSubgraph(desc, "🔍", childDesc))

      case RemoteDesc.FallBack(primaryDesc, fallbackDesc) =>
        State
          .define(desc, node("Fallback 🪂"))
          .andThen(run(primaryDesc))
          .andThen(State.addRelation(desc, primaryDesc, "Primary ✅"))
          .andThen(run(fallbackDesc))
          .andThen(State.addRelation(desc, fallbackDesc, "Fallback ⚠"))

      case RemoteDesc.JrpcFailover(primaryDesc, secondaryDesc, _) =>
        State
          .define(desc, node("JrpcFailover 🔁"))
          .andThen(run(primaryDesc))
          .andThen(State.addRelation(desc, primaryDesc, "Primary ✅"))
          .andThen(run(secondaryDesc))
          .andThen(State.addRelation(desc, secondaryDesc, "Secondary ⚠"))

      case RemoteDesc.Switch(childrenDesc, defaultDesc) =>
        childrenDesc
          .foldLeft(State.define(desc, node("Method Switch 🔀"))) { case (previous, (method, branch)) =>
            previous.andThen(run(branch)).andThen(State.addRelation(desc, branch, method + "()"))
          }
          .andThen(run(defaultDesc))
          .andThen(State.addRelation(desc, defaultDesc, "Default()"))

  }

  private object Render
  private def node(label: String): Render = id => s"${id.show}[$label]"

  private def subgraph(state: State, label: String, child: RemoteDesc): Render = id => s"""subgraph ${node(label)(id)}
       |  ${state.id(child).show}
       |end""".stripMargin

  private def -->(state: State, label: String)(x: RemoteDesc, y: RemoteDesc) =
    s"${state.id(x).show} --$label--> ${state.id(y).show}"

  private case class Id(i: Int):
    def next: Id = Id(i + 1)

  private given Show[Id] = (t: Id) => s"id${t.i}"

}
