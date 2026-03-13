package lobster.pipeline.frontend

import cats.effect.IO
import fs2.concurrent.Channel
import lobster.HttpRequest
import lobster.ParserMode
import lobster.RequestBody
import lobster.circe.given
import lobster.pipeline.backend.LazyResponse
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.headers.`Content-Type`

class HttpFrontend(parserMode: ParserMode) extends Frontend:

  def routes(feed: (HttpRequest, Channel[IO, LazyResponse]) => IO[Unit]): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req =>
      given ParserMode = parserMode
      for
        body <- req.as[RequestBody]
        request = HttpRequest(req.uri.renderString, body, req.params)
        channel <- Channel.bounded[IO, LazyResponse](body.values.size)
        _       <- feed(request, channel).guarantee(channel.close.void).start
      yield Response[IO](Status.Ok)
        .withBodyStream(channel.stream.through(rebuildBatch(body.shape)))
        .withContentType(`Content-Type`(MediaType.application.json))
    }
