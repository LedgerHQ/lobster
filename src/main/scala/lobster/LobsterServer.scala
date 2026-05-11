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
import scala.io.Source
import scribe.cats.io.*

object LobsterServer {

  private def errorResponse(body: RequestBody, error: JrpcError): Stream[IO, ResponseFrame] =
    Stream.emits(body.toList).map(req => ResponseFrame.lobsterErrorResponse(req.id, error))

  private def unavailable(body: RequestBody): Stream[IO, ResponseFrame] =
    errorResponse(body, JrpcError(-32603, "No remote available", None))

  private inline def logRequestBody(inline log: String => IO[Unit])(uri: String, body: RequestBody): IO[Unit] =
    body.values.traverse_ : request =>
      import request.*
      val line = s"[${body.fingerprint}] --> $uri $method id=$id params=${params.fold("")(_.noSpaces)})"
      log(line)

  private def logRequestBodyDebug(uri: String, body: RequestBody): IO[Unit] =
    logRequestBody(debug)(uri, body)

  private def logRequestBodyWarn(uri: String, body: RequestBody): IO[Unit] =
    logRequestBody(warn)(uri, body)

  private def logResponse(uri: String, body: RequestBody): ResponseFrame => IO[Unit] =
    case ResponseFrame.BodyEnd(_, Some(ctx)) => debug(s"[${body.fingerprint}] <-- $uri ${ctx.value}")
    case ResponseFrame.BodyEnd(_, None)      => debug(s"[${body.fingerprint}] <-- $uri (id unknown)")
    case ResponseFrame.Error(id, _, None)    =>
      debug(s"[${body.fingerprint}] <-x $uri id=${id.show} RPC error from backend")
    case ResponseFrame.Error(id, _, Some(msg)) =>
      warn(s"[${body.fingerprint}] <-x $uri id=${id.show} RPC error (lobster internal): $msg")
    case _ => IO.unit

  private def logBodyCompleted(uri: String, body: RequestBody): Resource.ExitCase => IO[Unit] =
    case Resource.ExitCase.Succeeded =>
      debug(s"[${body.fingerprint}] <-- $uri Done: Succeeded")

    case Resource.ExitCase.Canceled =>
      logRequestBodyWarn(uri, body) *>
        warn(s"[${body.fingerprint}] <-- $uri Done: Canceled")

    case Resource.ExitCase.Errored(error) =>
      logRequestBodyWarn(uri, body) *>
        warn(s"[${body.fingerprint}] <-- $uri Done: Errored", error)

  private def logUnavailable(uri: String, body: RequestBody): IO[Unit] =
    warn(s"[${body.fingerprint}] [?] $uri No remote available")

  private def onErrorEmitFailure(uri: String, body: RequestBody)(error: Throwable): Stream[IO, ResponseFrame] =
    Stream.eval {
      IO.delay {
        val errorName         = error.getClass.getName
        val errorMessage      = error.getMessage
        val errorStackTrimmed = error.getStackTrace.take(10).map(_.toString)

        val details = Json.obj(
          "fingerprint" -> Json.fromString(body.fingerprint),
          "message"     -> Json.fromString(errorMessage),
          "stack"       -> Json.fromValues(errorStackTrimmed.map(Json.fromString))
        )

        ResponseFrame.lobsterErrorResponse(
          id = RequestID.Txt("__lobster_internal_error__"),
          error = JrpcError(-32603, errorName, Some(details))
        )
      }.flatTap(_ =>
        warn(
          s"[${body.fingerprint}] [!] Unexpected exception while streaming response from $uri",
          error
        )
      )
    }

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
                  .handleErrorWith(onErrorEmitFailure(uri, request))
                  .through(streams.encode(request.shape))
                  .prefetch
                  .onFinalizeCase(logBodyCompleted(uri, request))

                Response[IO](status)
                  .withEntity(body)(using jsonBytesEncoder)

              case RouteResult.NotFound =>
                val body = Stream.eval(logUnavailable(uri, request)) >>
                  unavailable(request)
                    .through(streams.encode(request.shape))

                Response[IO](Status.ServiceUnavailable)
                  .withEntity(body)(using jsonBytesEncoder)
            }
        }
        // Catch decoding errors for RequestBody and return a Bad Request empty response
        .handleErrorWith(e => info(e.getMessage) *> Response[IO](Status.BadRequest).withEmptyBody.pure)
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
          .make(IO(Source.fromResource("mermaid/mermaid.html")))(source => IO(source.close()))
          .use { source =>
            val htmlResponse = source.getLines().mkString("\n").replace("{{mermaid}}", flowchart)
            Response[IO](Status.Ok)
              .withBodyStream(Stream.emit(htmlResponse).through(fs2.text.utf8.encode))
              .withContentType(`Content-Type`(MediaType.text.html))
              .pure
          }
      }
      .onError(e => error("Failed to generate flowchart", e))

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
