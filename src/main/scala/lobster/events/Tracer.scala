package lobster.events

import lobster.*
import cats.effect.IO
import cats.effect.std.UUIDGen
import fs2.Stream

import java.util.UUID

case class Request(id: UUID, req: HttpRequest) extends Event
case class Response(id: UUID, res: HttpResponse) extends Event
case class HealthCheck(res: Boolean) extends Event

/**
 * A remote that will emit an event before and after each request
 */
class TraceRemote(inner: Remote, publisher: Event => IO[Unit]) extends Remote {
    override def apply(req: HttpRequest): IO[HttpResponse] = {
        for {
        uuid <- UUIDGen.randomUUID[IO]
        _ <- publisher(Request(uuid, req))
        res <- inner(req)
        _ <- publisher(Response(uuid, res))
        } yield res
    }
    
    override def healthCheck: IO[Boolean] =
      inner.healthCheck.flatTap(check => publisher(HealthCheck(check)))
}
