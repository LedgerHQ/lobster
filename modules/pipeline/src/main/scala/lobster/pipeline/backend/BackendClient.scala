package lobster.pipeline.backend

import cats.effect.IO
import fs2.Stream
import io.circe.syntax.*
import lobster.HttpRequest
import lobster.circe.given
import org.http4s.*
import org.http4s.circe.*
import org.http4s.client.Client

class BackendClient(client: Client[IO], uri: Uri):

  private val base: Request[IO] = Request[IO](method = Method.POST, uri = uri)

  def call(req: HttpRequest): IO[Stream[IO, LazyResponse]] =
    client.run(base.withEntity(req.body.asJson)).allocated.map { (response, release) =>
      response.body
        .through(ResponseScanner.scan)
        .onFinalize(release)
    }
