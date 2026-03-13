package lobster.pipeline.frontend

import cats.effect.IO
import fs2.concurrent.Channel
import lobster.HttpRequest
import lobster.pipeline.backend.LazyResponse
import org.http4s.HttpRoutes

class WsFrontend extends Frontend:

  def routes(feed: (HttpRequest, Channel[IO, LazyResponse]) => IO[Unit]): HttpRoutes[IO] =
    throw NotImplementedError("WebSocket frontend not yet implemented")
