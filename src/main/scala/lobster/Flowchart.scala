package lobster

import cats.Show
import cats.data.StateT
import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import lobster.RemoteDesc.LoadBalancer

private def mermaidLabel(desc: RemoteDesc): String = {
  desc match
    case RemoteDesc.Endpoint(uri, authToken) =>
      val url          = """(https?://)?(.*)""".r
      val formattedUri = uri match
        case url(_, rest) => rest
        case _            => uri
      s"[🌏 $formattedUri]"

    case RemoteDesc.CircuitBreaker(_, _, _, _, _) => "[Circuit Breaker]"

    case LoadBalancer(_) => "[Load Balancer]"

    case RemoteDesc.MapRequest(_, _) => "[💱]"
    case RemoteDesc.MapResponse(_, _) => "[💱]"
    case RemoteDesc.Tracer(_) => "[🔍]"
    case RemoteDesc.FallBack(_, _) => "[Fallback]"
    case RemoteDesc.Switch(_, _) => "[Method Switch]"
}

private case class Id(i: Int):
  def next: Id = Id(i + 1)

given Ordering[Id] = Ordering.by(_.i)

given Show[Id] = (t: Id) => s"id${t.i}"

object Flowchart {

  def apply(desc: RemoteDesc): IO[String] =
    run(desc).map { repr =>
      s"""flowchart TD
         |$repr""".stripMargin
    }.runA(Map.empty).use(IO.pure)

  private case class IdRemote(id: Id) extends Remote:
    def apply(req: HttpRequest): IO[Response] = IO.pure(Error.NoRemoteAvailable)

  private def mermaidId(remote: IdRemote) = remote.id.show

  private def run(desc: RemoteDesc): Eff[String] = {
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

      case LoadBalancer(remotes) =>
        def childRepr(remote: IdRemote, child: (RemoteDesc, Int)): Eff[String] = {
          for
            childRemote <- fetch(child._1)
            childRepr   <- run(child._1)
          yield s"""$childRepr
                  |${mermaidId(remote)} <--${child._2}--> ${mermaidId(childRemote)}""".stripMargin
        }

        for
          remote         <- fetch(desc)
          remoteMermaidId = mermaidId(remote)
          childrenRepr   <- remotes.map(c => childRepr(remote, c)).sequence.map(_.mkString("\n"))
        yield s"""$remoteMermaidId${mermaidLabel(desc)}
                |$childrenRepr""".stripMargin

      case RemoteDesc.MapRequest(childDesc, _) =>
        for
          remote     <- fetch(desc)
          child      <- fetch(childDesc)
          childRepr  <- run(childDesc)
          repr        =
            s"""${mermaidId(remote)}${mermaidLabel(desc)}
               |$childRepr
               |${mermaidId(remote)} --Request ➡ Request--> ${mermaidId(child)}""".stripMargin
        yield repr

      case RemoteDesc.MapResponse(childDesc, _) =>
        for
          remote     <- fetch(desc)
          child      <- fetch(childDesc)
          childRepr  <- run(childDesc)
          repr        =
            s"""${mermaidId(remote)}${mermaidLabel(desc)}
               |$childRepr
               |${mermaidId(child)} --Response ➡ Response--> ${mermaidId(remote)}""".stripMargin
        yield repr

      case RemoteDesc.Tracer(childDesc) =>
        for
            remote     <- fetch(desc)
            child      <- fetch(childDesc)
            childRepr  <- run(childDesc)
            repr        =
                s"""subgraph ${mermaidId(remote)}${mermaidLabel(desc)}
                 |  $childRepr
                 |end""".stripMargin
        yield repr

      case RemoteDesc.FallBack(primaryDesc, fallbackDesc) =>
        for
          remote      <- fetch(desc)
          primary     <- fetch(primaryDesc)
          fallback    <- fetch(fallbackDesc)
          primaryRepr <- run(primaryDesc)
          fallbackRepr <- run(fallbackDesc)
          repr        =
            s"""${mermaidId(remote)}${mermaidLabel(desc)}
               |$primaryRepr
               |${mermaidId(remote)} <--Primary ✅--> ${mermaidId(primary)}
               |$fallbackRepr
               |${mermaidId(remote)} <--Fallback ⚠--> ${mermaidId(fallback)}""".stripMargin
        yield repr

      case RemoteDesc.Switch(childrenDesc, defaultDesc) =>
        def childRepr(remote: IdRemote, method: String, childDesc: RemoteDesc): Eff[String] =
            for
                child <- fetch(childDesc)
                childRepr <- run(childDesc)
            yield s"""$childRepr
                    |${mermaidId(remote)} <--$method()--> ${mermaidId(child)}""".stripMargin
        for
          remote    <- fetch(desc)
          remotes   <- childrenDesc.traverse((method, desc) => fetch(desc).tupleLeft(method))
          default   <- fetch(defaultDesc)
          childrenRepr <- childrenDesc.traverse((method, childDesc) => childRepr(remote, method, childDesc))
          defaultRepr <- run(defaultDesc)
          repr       =
            s"""${mermaidId(remote)}${mermaidLabel(desc)}
               |${childrenRepr.mkString("\n")}
               |$defaultRepr
               |${mermaidId(remote)} <--Default--> ${mermaidId(default)}""".stripMargin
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
}
