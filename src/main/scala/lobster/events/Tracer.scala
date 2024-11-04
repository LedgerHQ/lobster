package lobster.events

import cats.effect.IO
import cats.effect.std.UUIDGen
import java.util.UUID
import lobster.*

object Tracer:
  case class Request(id: UUID, req: HttpRequest)   extends Event
  case class Response(id: UUID, res: HttpResponse) extends Event

/**
 * A remote that will emit an event before and after each request
 */
class Tracer(inner: Remote)(using publisher: Event => IO[Unit]) extends Remote {
  override def apply(req: HttpRequest): IO[HttpResponse] = {
    for {
      uuid <- UUIDGen.randomUUID[IO]
      _    <- publisher(Tracer.Request(uuid, req))
      res  <- inner(req)
      _    <- publisher(Tracer.Response(uuid, res))
    } yield res
  }

  override def healthCheck: IO[Boolean] = inner.healthCheck
}
