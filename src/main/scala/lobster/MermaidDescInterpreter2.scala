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

  def run(desc: RemoteDesc): String = run(Id(0), desc)._3

  private type NextId   = Id
  private type RemoteId = Id
  def run(id: Id, desc: RemoteDesc): (RemoteId, NextId, String) =
    desc match
      case RemoteDesc.Endpoint(uri, authToken)            =>
        val thisId       = id.next
        // we need to remove the protocol from the uri because mermaid try to parse a link
        val url          = """(https?://)?(.*)""".r
        val formattedUri = uri match
          case url(_, rest) => rest
          case _            => uri
        val repr         = s"${thisId.show}[🌏 $formattedUri]"
        (thisId, thisId, repr)

      case RemoteDesc.CircuitBreaker(guarded, _, _, _, _) =>
        val thisId                   = id.next
        val (childId, nextId, child) = run(thisId, guarded)
        val repr                     =
          s"""subgraph ${thisId.show} [Circuit Breaker]
             |  $child
             |end
             |""".stripMargin
        (thisId, nextId, repr)

      case LoadBalancer(remotes)                          =>
        val thisId = id.next
        val repr   = s"${thisId.show}[Load Balancer]\n"
        val acc    = remotes.foldLeft((thisId, StringBuilder(repr))) { (acc: (NextId, StringBuilder), child: (RemoteDesc, Int)) =>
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
