package lobster

import cats.Show
import cats.data.State
import cats.data.StateT
import cats.effect.ResourceIO
import cats.syntax.all.*
import lobster.RemoteDesc.LoadBalancer

object MermaidDescInterpreter2:

  case class Id(i: Int):
    def next = Id(i + 1)

  given Show[Id] = new Show[Id]:
    override def show(t: Id): String = s"id${t.i}"

  private def mermaidId(desc: RemoteDesc, id: Id): String = {
    desc match
      case RemoteDesc.Endpoint(uri, authToken) =>
        val url          = """(https?://)?(.*)""".r
        val formattedUri = uri match
          case url(_, rest) => rest
          case _            => uri
        s"${id.show}[🌏 $formattedUri]"

      case RemoteDesc.CircuitBreaker(guarded, _, _, _, _) =>
        s"""${id.show}[Circuit Breaker]""".stripMargin

      case LoadBalancer(_) =>
        s"${id.show}[Load Balancer]"
  }

  given Show[RemoteDesc.Endpoint] = new Show[RemoteDesc.Endpoint]:
    override def show(t: RemoteDesc.Endpoint): String = s"🌏 ${t.uri}"

  def run(desc: RemoteDesc): String = run(Id(0), desc)._3

  private type NextId   = Id
  private type RemoteId = Id
  def run[T <: RemoteDesc](id: Id, desc: T): (RemoteId, NextId, String) =
    desc match
      case RemoteDesc.Endpoint(uri, authToken) =>
        val thisId       = id.next
        (thisId, thisId, mermaidId(desc, thisId))

      case RemoteDesc.CircuitBreaker(guarded, _, _, _, _) =>
        val thisId                   = id.next
        val (childId, nextId, child) = run(thisId, guarded)
        val repr                     =
          s"""subgraph ${mermaidId(desc, thisId)}
             |  $child
             |end
             |""".stripMargin
        (thisId, nextId, repr)

      case LoadBalancer(remotes) =>
        val thisId = id.next
        val acc    = remotes.foldLeft((thisId, StringBuilder(mermaidId(desc, thisId) + "\n"))) { (acc: (NextId, StringBuilder), child: (RemoteDesc, Int)) =>
          val (currentId, builder)                 = acc
          val (childRemote, weight)                = child
          val (childId, nextId: NextId, childRepr) = run(currentId, childRemote)
          val childRel                             =
            s"""$childRepr
               |${thisId.show} --$weight--> ${childId.show}
               |""".stripMargin
          (nextId, builder.append(childRel))
        }
        (thisId, acc._1, acc._2.result())
