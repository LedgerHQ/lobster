package lobster.remotes

import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import lobster.HttpRequest
import lobster.HttpResponse
import lobster.Remote
import scribe.cats.io.*

class Fallback(primary: Remote, secondary: Remote) extends Remote:

  val selectP = OptionT.whenM(primary.healthCheck) {
    primary.pure[IO]
  }

  val selectS = OptionT.whenM(secondary.healthCheck) {
    info("Using Fallback").as(secondary)
  }

  val select = (selectP orElse selectS)

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    select.flatMap(remote => remote(req))

  override def healthCheck: IO[Boolean] = select.isDefined
