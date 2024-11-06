package lobster.events

import cats.effect.IO
import cats.effect.std.UUIDGen
import java.util.UUID
import lobster.*

object Tracer:
  case class IdentifiedRequest(id: UUID, req: HttpRequest) extends Event
  case class IdentifiedResponse(id: UUID, res: Response)   extends Event

/**
 * A remote that will emit an event before and after each request
 */
class Tracer(inner: Remote)(using publisher: Event => IO[Unit]) extends Remote {
  override def apply(req: HttpRequest): IO[Response] = {
    for {
      uuid <- UUIDGen.randomUUID[IO]
      _    <- publisher(Tracer.IdentifiedRequest(uuid, req))
      res  <- inner(req)
      _    <- publisher(Tracer.IdentifiedResponse(uuid, res))
    } yield res
  }

  override def healthCheck: IO[Boolean] = inner.healthCheck
}
