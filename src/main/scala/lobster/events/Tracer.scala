package lobster.events

import cats.data.OptionT
import cats.effect.IO
import cats.effect.std.UUIDGen
import java.util.UUID
import lobster.*

object Tracer:
  case class IdentifiedRequest(id: UUID, req: HttpRequest)   extends Event
  case class IdentifiedResponse(id: UUID, res: HttpResponse) extends Event

/**
 * A remote that will emit an event before and after each request
 */
class Tracer(inner: Remote)(using publisher: Event => IO[Unit]) extends Remote {
  val uuids = UUIDGen[[a] =>> OptionT[IO, a]]
  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] = {
    for {
      uuid <- uuids.randomUUID
      _    <- OptionT.liftF(publisher(Tracer.IdentifiedRequest(uuid, req)))
      res  <- inner(req)
      _    <- OptionT.liftF(publisher(Tracer.IdentifiedResponse(uuid, res)))
    } yield res
  }

  override def healthCheck: IO[Boolean] = inner.healthCheck
}
