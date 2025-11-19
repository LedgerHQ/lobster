package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import fs2.Chunk
import fs2.Stream
import fs2.data.json.Token
import fs2.data.json.circe.*
import io.circe.Json
import lobster.*
import lobster.circe.given
import lobster.desc.RemoteDesc
import lobster.mermaid.Flowchart
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.`Content-Type`
import org.http4s.server.Server

object LobsterServer {

  private def errorResponse(body: RequestBody, error: JrpcError): Stream[IO, WireResponse] =
    Stream.emits(body.toList).map(req => lobster.WireResponse(req.id, None, Some(error)))

  private def unavailable(body: RequestBody): Stream[IO, WireResponse] =
    errorResponse(body, JrpcError(-32603, "No remote available", None))

  private inline def logRequestBody(inline log: String => IO[Unit])(uri: String, body: RequestBody): IO[Unit] =
    body.values.traverse_ : request =>
      import request.*
      val line = s"[${body.fingerprint}] --> $uri $method id=$id params=${params.fold("")(_.noSpaces)})"
      log(line)

  private def logRequestBodyDebug(uri: String, body: RequestBody): IO[Unit] =
    logRequestBody(scribe.cats.io.debug)(uri, body)

  private def logRequestBodyWarn(uri: String, body: RequestBody): IO[Unit] =
    logRequestBody(scribe.cats.io.warn)(uri, body)

  private def logResponse(uri: String, body: RequestBody): LazyResponse[IO] => IO[Unit] = response =>
    import response.*
    if errored
    then scribe.cats.io.warn(s"[${body.fingerprint}] <-x $uri $id errored")
    else scribe.cats.io.debug(s"[${body.fingerprint}] <-- $uri $id")

  private def logBodyCompleted(uri: String, body: RequestBody): Resource.ExitCase => IO[Unit] =
    case Resource.ExitCase.Succeeded =>
      scribe.cats.io.debug(s"[${body.fingerprint}] <-- $uri Done: Succeeded")

    case Resource.ExitCase.Canceled =>
      logRequestBodyWarn(uri, body) *>
        scribe.cats.io.warn(s"[${body.fingerprint}] <-- $uri Done: Canceled")

    case Resource.ExitCase.Errored(error) =>
      logRequestBodyWarn(uri, body) *>
        scribe.cats.io.warn(s"[${body.fingerprint}] <-- $uri Done: Errored", error)

  private def logUnavailable(uri: String, body: RequestBody): IO[Unit] =
    scribe.cats.io.warn(s"[${body.fingerprint}] [?] $uri No remote available")

  private def onErrorEmitFailure(body: RequestBody)(error: Throwable): Stream[IO, WireResponse] =
    val errorName         = error.getClass.getName
    val errorMessage      = error.getMessage
    val errorStackTrimmed = error.getStackTrace.take(10).map(ste => ste.toString())

    val details = Json.obj(
      "fingerprint" -> Json.fromString(body.fingerprint),
      "message"     -> Json.fromString(errorMessage),
      "stack"       -> Json.fromValues(errorStackTrimmed.map(Json.fromString))
    )

    val failure = WireResponse(
      id = RequestID.Txt("__lobster_internal_error__"),
      result = None,
      error = Some(JrpcError(-32603, errorName, Some(details)))
    )

    Stream.eval(scribe.cats.io.warn(s"[${body.fingerprint}] [!] Stream failed", error)) >>
      Stream.emit(failure)

  private def onErrorEmitTokens(body: RequestBody)(error: Throwable): Stream[IO, Token] =
    onErrorEmitFailure(body)(error).through(fs2.data.json.codec.serialize)

  private val jsonBytesEncoder = EntityEncoder
    .streamEncoder[IO, Chunk[Byte]]
    .withContentType(`Content-Type`(MediaType.application.json))

  def routes(remote: Remote, parserMode: ParserMode): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req =>
      given ParserMode = parserMode
      req
        .as[RequestBody]
        .flatMap { request =>
          val uri = req.uri.renderString

          logRequestBodyDebug(uri, request) *>
            remote(lobster.HttpRequest(uri, request, req.params)).map {
              case RouteResult.Found(lobster.HttpResponse(status, response)) =>
                val body = response
                  .evalTap(logResponse(uri, request))
                  .through(streams.repackObjects)
                  .handleErrorWith(onErrorEmitTokens(request))
                  .through(streams.encode(request.shape))
                  .prefetch
                  .onFinalizeCase(logBodyCompleted(uri, request))

                Response[IO](status)
                  .withEntity(body.chunks)(using jsonBytesEncoder)

              case RouteResult.NotFound =>
                val body = Stream.eval(logUnavailable(uri, request)) >>
                  unavailable(request)
                    .through(fs2.data.json.codec.serialize)
                    .through(streams.encode(request.shape))

                Response[IO](Status.ServiceUnavailable)
                  .withEntity(body.chunks)(using jsonBytesEncoder)
            }
        }
        // Catch decoding errors for RequestBody and return a Bad Request empty response
        .handleErrorWith(e => scribe.cats.io.info(e.getMessage) *> Response[IO](Status.BadRequest).withEmptyBody.pure)
    }

  def app(remote: Remote, parserMode: ParserMode): HttpApp[IO] =
    routes(remote, parserMode).orNotFound

  def entrypoint(host: Host, port: Port, remote: Remote, parserMode: ParserMode): Resource[IO, Server] =
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app(remote, parserMode))
      .build

  def adminRoutes(remote: Remote, desc: RemoteDesc): HttpRoutes[IO] = {
    HttpRoutes.of[IO] {
      case GET -> Root / "admin" / "probes" / "healthz" => Ok()
      case GET -> Root / "admin" / "probes" / "health"  =>
        remote.healthCheck.flatMap {
          case true  => Ok()
          case false => ServiceUnavailable()
        }
      case GET -> Root / "admin" / "flowchart" =>
        val flowchart = Flowchart(desc).trim
        Resource.make(IO(scala.io.Source.fromResource("mermaid/mermaid.html")))(source => IO(source.close()))
          .use { source =>
            val htmlResponse = source.getLines().mkString("\n").replace("{{mermaid}}", flowchart)
            Response[IO](Status.Ok)
              .withBodyStream(Stream.emit(htmlResponse).through(fs2.text.utf8.encode))
              .withContentType(`Content-Type`(MediaType.text.html))
              .pure
          }
    }
  }

  def adminApp(remote: Remote, desc: RemoteDesc): HttpApp[IO] =
    adminRoutes(remote, desc).orNotFound

  def admin(host: Host, port: Port, remote: Remote, desc: RemoteDesc): Resource[IO, Server] =
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(adminApp(remote, desc))
      .build
}


/***
 val flowchart = Flowchart(desc).trim
 for {
 /***
 source       <- scala.io.Source.fromFile("mermaid/mermaid.html").getLines().mkString("\n")
 s            <- IO(scala.io.Source.fromFile("mermaid/mermaid.html")).bracket { source =>
 IO(source.getLines().mkString("\n"))
 }(source => IO(source.close()))
 */
 r <- Resource.make(IO(scala.io.Source.fromFile("mermaid/mermaid.html")))(source => IO(source.close()))
 h <- Resource.eval(r.getLines().mkString("\n").replace("{{mermaid}}", flowchart))
 /***
 htmlTemplate <- IO(source.getLines().mkString("\n"))
 htmlContent = htmlTemplate.replace("{{mermaid}}", flowchart)
 */
 res <- Resource.pure(
 Response[IO](Status.Ok)
 .withBodyStream(Stream.emit(h).through(fs2.text.utf8.encode))
 .withContentType(`Content-Type`(MediaType.text.html))
 )
 } yield res
**/


/***
 * val flowchart = Flowchart(desc).trim
        for {
          r <- Resource.make(IO(scala.io.Source.fromFile("mermaid/mermaid.html")))(source => IO(source.close()))
          h <- Resource.eval(r.getLines().mkString("\n").replace("{{mermaid}}", flowchart))
          res <- Resource.pure(
            Response[IO](Status.Ok)
              .withBodyStream(Stream.emit(h).through(fs2.text.utf8.encode))
              .withContentType(`Content-Type`(MediaType.text.html))
          )
        } yield res
        ***/



/***
 val flowchart = Flowchart(desc).toString.trim
 IO {
 val source = scala.io.Source.fromResource("mermaid/mermaid.html")
 val htmlTemplate = try {
 source.getLines().mkString("\n")
 } finally {
 source.close()
 }
 val htmlContent = htmlTemplate.replace("{{mermaid}}", flowchart)
 Response[IO](Status.Ok)
 .withBodyStream(Stream.emit(htmlContent).through(fs2.text.utf8.encode))
 .withContentType(`Content-Type`(MediaType.text.html))
 }
***/