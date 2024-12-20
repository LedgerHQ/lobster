package lobster.mermaid

import cats.Show
import cats.data.StateT
import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import lobster.*

case class Id(i: Int):
  def next = Id(i + 1)

given Ordering[Id] = Ordering.by(_.i)

given Show[Id]                                     = new Show[Id]:
  override def show(t: Id): String = s"id${t.i}"

case class IdRemote(id: Id) extends Remote:
  def apply(req: HttpRequest): IO[Response] = IO.pure(Error.NoRemoteAvailable)

def mermaidId(remote: IdRemote) = remote.id.show

def run(desc: RemoteDesc): Eff[String] = {
  desc match
    case RemoteDesc.Endpoint(uri, _) =>
      for
        remote <- fetch(desc)
        repr    = s"${mermaidId(remote)}${mermaidLabel(desc)}"
      yield repr

    case RemoteDesc.CircuitBreaker(guarded, _, _, _, _) =>
      for
        remote         <- fetch(desc)
        remoteMermaidId = mermaidId(remote)
        childRepr      <- run(guarded)
        repr            = s"""subgraph $remoteMermaidId${mermaidLabel(desc)}
                             |  $childRepr
                             |end""".stripMargin
      yield repr

    case RemoteDesc.LoadBalancer(remotes) =>
      def childRepr(remote: IdRemote, child: (RemoteDesc, Int)): Eff[String] = {
        for
          childRemote <- fetch(child._1)
          childRepr   <- run(child._1)
        yield s"""$childRepr
                 |${mermaidId(remote)} --${child._2}--> ${mermaidId(childRemote)}""".stripMargin
      }
      for
        remote         <- fetch(desc)
        remoteMermaidId = mermaidId(remote)
        childrenRepr   <- remotes.map(c => childRepr(remote, c)).sequence.map(_.mkString("\n"))
      yield s"""$remoteMermaidId${mermaidLabel(desc)}
               |$childrenRepr""".stripMargin

    case RemoteDesc.MapRequest(childDesc,_) =>
        for
            remote <- fetch(desc)
            child <- fetch(childDesc)
            childRepr <- run(childDesc)
            repr    =
              s"""${mermaidId(remote)}${mermaidLabel(desc)}
                 |$childRepr
                 |${mermaidId(remote)} --Request➡Request--> ${mermaidId(child)}""".stripMargin
        yield repr
}

private def fetch(desc: RemoteDesc): Eff[IdRemote] = {
  for
    env    <- StateT.get[ResourceIO, Env]
    remote <- env.get(desc) match
                case Some(remote: IdRemote) => remote.pure[Eff]
                case _                      => newRemote(desc)
  yield remote
}

private def newRemote(desc: RemoteDesc): Eff[IdRemote] = {
  for
    id    <- maxId
    remote = IdRemote(id.next)
    _     <- store(desc, remote)
  yield remote
}

private def maxId: Eff[Id] =
  for
    env <- StateT.get[ResourceIO, Env]
    max  = env.values
             .collect { case IdRemote(id) =>
               id
             }
             .maxOption
             .getOrElse(Id(0))
  yield max

private def store(desc: RemoteDesc, remote: Remote): Eff[Unit] =
  StateT.modify[ResourceIO, Env](env => env + (desc -> remote))

private def mermaidLabel(desc: RemoteDesc): String = {
  desc match
    case RemoteDesc.Endpoint(uri, authToken) =>
      val url          = """(https?://)?(.*)""".r
      val formattedUri = uri match
        case url(_, rest) => rest
        case _            => uri
      s"[🌏 $formattedUri]"

    case RemoteDesc.CircuitBreaker(_, _, _, _, _) => "[Circuit Breaker]"

    case RemoteDesc.LoadBalancer(_) =>
      "[Load Balancer]"

    case RemoteDesc.MapRequest(_,_) => "[💱]"
}
