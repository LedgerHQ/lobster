package lobster

import cats.Show
import cats.data.State
import cats.data.StateT
import cats.effect.ResourceIO
import cats.syntax.all.*
import lobster.RemoteDesc.LoadBalancer

object MermaidDescInterpreter2:

  case class Id(i: Int):
    def next = Id(i+1)

  given Show[Id] = new Show[Id]:
    override def show(t: Id): String = s"id${t.i}"

  def run(desc: RemoteDesc): String = run(Id(0), desc)._2

  def run(counter: Id, desc: RemoteDesc): (Id, String) =
    desc match
      case RemoteDesc.Endpoint(uri, authToken)            =>
        val thisId  =co + 1
        // we need to remove the protocol from the uri because mermaid try to parse a link
        val url          = """(https?://)?(.*)""".r
        val formattedUri = uri match
          case url(_, rest) => rest
          case _            => uri
        val repr         = s"id$thisId[🌏 $formattedUri]"
        (thisId, repr)
      case RemoteDesc.CircuitBreaker(guarded, _, _, _, _) =>
        val thisCounter           = counter + 1
        val (childCounter, child) = run(thisCounter, guarded)
        val repr                  = s"""subgraph id$thisCounter [Circuit Breaker]
             |  $child
             |end
             |""".stripMargin
        (childCounter, repr)
      case LoadBalancer(remotes)                          =>
        val thisCounter = counter + 1
        val thisId      = s"id$thisCounter"
        val repr        = s"$thisId[Load Balancer]"
        val acc         = remotes.foldLeft((thisCounter, StringBuilder(repr))) { (acc: (Int, StringBuilder), child: (RemoteDesc, Int)) =>
          val (currentCounter, builder) = acc
          val (childRemote, weight)     = child
          val (childCounter, childRepr) = run(currentCounter, childRemote)
          val childId                   = s"id$childCounter"
          val childRel                  =
            s"""
               |$childRepr
               |$thisId --$weight--> $childId
               |""".stripMargin
          (childCounter, builder.append(childRel))
        }
        (acc._1, acc._2.result())
