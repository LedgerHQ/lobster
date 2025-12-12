// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.Kleisli
import cats.data.OptionT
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

  def routes(remotes: Map[Uri.Path, Remote], parserMode: ParserMode): HttpRoutes[IO] =
    val dispatch = remotes.view.mapValues(remote => branch(remote, parserMode)).toMap
    Kleisli: req =>
      dispatch.get(req.uri.path) match
        case Some(route) => route(req)
        case None        => OptionT.none

  def branch(remote: Remote, parserMode: ParserMode): HttpRoutes[IO] =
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

  def singleEntrypoint(host: Host, port: Port, remote: Remote, parserMode: ParserMode): Resource[IO, Server] =
    val app = routes(Map(Uri.Path.Root -> remote), parserMode).orNotFound
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app)
      .build

  def multiEntrypoint(
      host: Host,
      port: Port,
      remotes: Map[Uri.Path, Remote],
      parserMode: ParserMode
  ): Resource[IO, Server] =
    val app = routes(remotes, parserMode).orNotFound
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app)
      .build

  def health(check: IO[Boolean]): IO[Response[IO]] =
    check.flatMap {
      case true  => Ok()
      case false => ServiceUnavailable()
    }

  def flowchart(remote: Remote): IO[Response[IO]] =
    Flowchart
      .applyIO(remote)
      .flatMap { flowchart =>
        Resource
          .make(IO(scala.io.Source.fromResource("mermaid/mermaid.html")))(source => IO(source.close()))
          .use { source =>
            val htmlResponse = source.getLines().mkString("\n").replace("{{mermaid}}", flowchart)
            Response[IO](Status.Ok)
              .withBodyStream(Stream.emit(htmlResponse).through(fs2.text.utf8.encode))
              .withContentType(`Content-Type`(MediaType.text.html))
              .pure
          }
      }
      .onError(e => scribe.cats.io.error("Failed to generate flowchart", e))

  def singleAdminRoutes(remote: Remote): HttpRoutes[IO] = {
    HttpRoutes.of[IO] {
      case GET -> Root / "admin" / "probes" / "healthz" => Ok()
      case GET -> Root / "admin" / "probes" / "health"  => health(remote.healthCheck)
      case GET -> Root / "admin" / "flowchart"          => flowchart(remote)
    }
  }

  def multiAdminRoutes(remotes: Map[Uri.Path, Remote]): HttpRoutes[IO] = {
    val rootCheck = remotes.values.foldLeft(IO.pure(false)): (check, remote) =>
      (check, remote.healthCheck).mapN(_ || _)

    val rootAdmin = HttpRoutes.of[IO] {
      case GET -> Root / "admin" / "probes" / "healthz" => Ok()
      case GET -> Root / "admin" / "probes" / "health"  => health(rootCheck)
    }

    def adminForRemote(path: Uri.Path, remote: Remote): HttpRoutes[IO] =
      HttpRoutes.of[IO] {
        case GET -> `path` / "admin" / "probes" / "healthz" => Ok()
        case GET -> `path` / "admin" / "probes" / "health"  => health(remote.healthCheck)
        case GET -> `path` / "admin" / "flowchart"          => flowchart(remote)
      }

    remotes.map(adminForRemote).foldLeft(rootAdmin)(_ <+> _)

  }

  def singleAdmin(host: Host, port: Port, remote: Remote): Resource[IO, Server] =
    val app = singleAdminRoutes(remote).orNotFound
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app)
      .build

  def multiAdmin(host: Host, port: Port, remotes: Map[Uri.Path, Remote]): Resource[IO, Server] =
    val app = multiAdminRoutes(remotes).orNotFound
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app)
      .build
}
