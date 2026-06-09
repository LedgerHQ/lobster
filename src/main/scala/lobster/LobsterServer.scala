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
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import io.circe.Json
import io.circe.JsonObject
import io.circe.syntax.*
import lobster.*
import lobster.circe.given
import lobster.mermaid.Flowchart
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.`Content-Type`
import org.http4s.headers.`Retry-After`
import org.http4s.server.Server
import org.http4s.server.websocket.WebSocketBuilder2
import org.http4s.websocket.WebSocketFrame
import org.typelevel.ci.*
import scala.io.Source
import scala.util.matching.Regex
import scribe.cats.io.*

object LobsterServer {

  private def errorResponse(body: RequestBody, error: JrpcError): Stream[IO, ResponseFrame] =
    Stream.emits(body.toList).map(req => ResponseFrame.lobsterErrorResponse(req.id, error))

  private def unavailable(body: RequestBody): Stream[IO, ResponseFrame] =
    errorResponse(body, JrpcError(-32603, "No remote available", None))

  private def exhausted(body: RequestBody): Stream[IO, ResponseFrame] =
    errorResponse(body, JrpcError(-32005, "Backpressure: rate limit exhausted", None))

  private inline def logRequestBody(inline log: String => IO[Unit])(uri: String, body: RequestBody): IO[Unit] =
    body.values.traverse_ : request =>
      import request.*
      val line = s"[${body.fingerprint}] --> $uri $method id=$id params=${params.fold("")(_.noSpaces)})"
      log(line)

  private def logRequestBodyDebug(uri: String, body: RequestBody): IO[Unit] =
    logRequestBody(debug)(uri, body)

  private def logRequestBodyWarn(uri: String, body: RequestBody): IO[Unit] =
    logRequestBody(warn)(uri, body)

  private def logNodeRpcError(
      uri: String,
      body: RequestBody,
      req: WireRequest,
      raw: Chunk[Byte]
  ): IO[Unit] =
    val rpcError = lobster.circe.decodeRpcError(raw)
    warn(
      s"[${body.fingerprint}] --> $uri ${req.method.value} id=${req.id.show} params=${req.params.fold("")(_.noSpaces)})"
    ) *>
      warn(
        StructuredLog(
          message =
            s"[${body.fingerprint}] <-x $uri ${req.method.value} id=${req.id.show} RPC error from node: ${rpcError.map(_.message).getOrElse("unknown")}",
          extra = JsonObject(
            "rpc.method"       -> req.method.value.asJson,
            "rpc.errorCode"    -> rpcError.map(_.code).asJson,
            "rpc.errorMessage" -> rpcError.map(_.message).asJson
          )
        )
      )

  private def logResponse(
      uri: String,
      body: RequestBody,
      byID: Map[RequestID, WireRequest],
      logMethodPattern: Option[Regex]
  ): ResponseFrame => IO[Unit] =
    case ResponseFrame.BodyEnd(_, Some(ctx)) => debug(s"[${body.fingerprint}] <-- $uri ${ctx.value}")
    case ResponseFrame.BodyEnd(_, None)      => debug(s"[${body.fingerprint}] <-- $uri (id unknown)")
    case ResponseFrame.Error(id, raw, None)  =>
      byID.get(id) match
        case Some(req) if logMethodPattern.exists(_.findFirstIn(req.method.value).isDefined) =>
          logNodeRpcError(uri, body, req, raw)
        case _ =>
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
        warn(
          s"[${body.fingerprint}] <-- $uri Done: Errored (${error.getMessage})",
          error
        )

  private def logUnavailable(uri: String, body: RequestBody): IO[Unit] =
    warn(s"[${body.fingerprint}] [?] $uri No remote available")

  private def logExhausted(uri: String, body: RequestBody): IO[Unit] =
    warn(s"[${body.fingerprint}] [⏳] $uri rate limit exhausted")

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

  def routes(frontends: Map[Uri.Path, Frontend], parserMode: ParserMode): HttpRoutes[IO] =
    val dispatch = frontends.view.mapValues(frontend => branch(frontend, parserMode)).toMap
    Kleisli: req =>
      dispatch.get(req.uri.path) match
        case Some(route) => route(req)
        case None        => OptionT.none

  def branch(frontend: Frontend, parserMode: ParserMode): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case req =>
      given ParserMode = parserMode
      req
        .as[RequestBody]
        .flatMap { request =>
          val uri = req.uri.renderString

          logRequestBodyDebug(uri, request) *>
            frontend.remote(lobster.HttpRequest(uri, request, req.params)).map {
              case RouteResult.Found(lobster.HttpResponse(status, response), rateLimit) =>
                val httpRequest = lobster.HttpRequest(uri, request, req.params)
                val body        = response
                  .evalTap(
                    logResponse(uri, request, httpRequest.byID, frontend.logMethodPattern)
                  )
                  .handleErrorWith(onErrorEmitFailure(uri, request))
                  .through(streams.encode(request.shape))
                  .prefetch
                  .onFinalizeCase(logBodyCompleted(uri, request))

                val resp = Response[IO](status)
                  .withEntity(body)(using jsonBytesEncoder)

                rateLimit.fold(resp): rl =>
                  resp.putHeaders(
                    Header.Raw(ci"X-RateLimit-Limit", rl.limit.toString),
                    Header.Raw(ci"X-RateLimit-Remaining", rl.remaining.toString),
                    Header.Raw(ci"X-RateLimit-Reset", rl.resetAt.getEpochSecond.toString)
                  )

              case RouteResult.NotFound =>
                val body = Stream.eval(logUnavailable(uri, request)) >>
                  unavailable(request)
                    .through(streams.encode(request.shape))

                Response[IO](Status.ServiceUnavailable)
                  .withEntity(body)(using jsonBytesEncoder)

              case RouteResult.Exhausted(rateLimit) =>
                val body = Stream.eval(logExhausted(uri, request)) >>
                  exhausted(request)
                    .through(streams.encode(request.shape))

                Response[IO](Status.TooManyRequests)
                  .withEntity(body)(using jsonBytesEncoder)
                  .putHeaders(
                    `Retry-After`.unsafeFromLong(rateLimit.retryAfter.toSeconds),
                    Header.Raw(ci"X-RateLimit-Limit", rateLimit.limit.toString),
                    Header.Raw(ci"X-RateLimit-Remaining", rateLimit.remaining.toString),
                    Header.Raw(ci"X-RateLimit-Reset", rateLimit.resetAt.getEpochSecond.toString)
                  )
            }
        }
        // Catch decoding errors for RequestBody and return a Bad Request empty response
        .handleErrorWith(e => info(e.getMessage) *> Response[IO](Status.BadRequest).withEmptyBody.pure)
    }

  private def framesToWsText: Pipe[IO, ResponseFrame, WebSocketFrame] =
    def go(s: Stream[IO, ResponseFrame], acc: Chunk[Byte]): Pull[IO, WebSocketFrame, Unit] =
      s.pull.uncons1.flatMap:
        case Some((frame, rest)) =>
          val next = acc ++ frame.bytes
          frame match
            case _: ResponseFrame.BodyEnd | _: ResponseFrame.Error =>
              Pull.output1(WebSocketFrame.Text(new String(next.toArray, "UTF-8"))) >> go(rest, Chunk.empty)
            case _ => go(rest, next)
        case None =>
          if acc.isEmpty then Pull.done
          else Pull.output1(WebSocketFrame.Text(new String(acc.toArray, "UTF-8")))
    in => go(in, Chunk.empty).stream

  private def rejectFrame(code: Int, message: String): ResponseFrame =
    ResponseFrame.lobsterErrorResponse(RequestID.Num(0), JrpcError(code, message, None))

  private def parseWsFrame(str: String)(using ParserMode): Either[ResponseFrame, RequestBody] =
    io.circe.parser.parse(str) match
      case Left(_)                     => Left(rejectFrame(-32700, "Parse error"))
      case Right(json) if json.isArray =>
        Left(rejectFrame(-32600, "Invalid Request: batches are not supported on WebSocket"))
      case Right(json) =>
        json.as[RequestBody] match
          case Right(body) => Right(body)
          case Left(err)   => Left(rejectFrame(-32600, s"Invalid Request: ${err.getMessage}"))

  def wsPipe(frontend: Frontend, path: String)(using ParserMode): Pipe[IO, WebSocketFrame, WebSocketFrame] =
    inbound =>
      inbound
        .collect { case t: WebSocketFrame.Text => t.str }
        .map { str =>
          parseWsFrame(str) match
            case Left(err)   => Stream.emit(err).through(framesToWsText)
            case Right(body) =>
              val httpReq = lobster.HttpRequest(path, body, Map.empty)
              Stream
                .eval(logRequestBodyDebug(path, body) *> frontend.remote(httpReq))
                .flatMap {
                  case RouteResult.Found(lobster.HttpResponse(_, response), _) =>
                    response
                      .evalTap(logResponse(path, body, httpReq.byID, frontend.logMethodPattern))
                      .handleErrorWith(onErrorEmitFailure(path, body))
                  case RouteResult.NotFound =>
                    Stream.eval(logUnavailable(path, body)) >> unavailable(body)
                  case RouteResult.Exhausted(_) =>
                    Stream.eval(logExhausted(path, body)) >> exhausted(body)
                }
                .through(framesToWsText)
        }
        .parJoinUnbounded

  def wsRoutes(
      frontends: Map[Uri.Path, Frontend],
      parserMode: ParserMode,
      wsb: WebSocketBuilder2[IO]
  ): HttpRoutes[IO] =
    given ParserMode = parserMode
    Kleisli: req =>
      frontends.get(req.uri.path) match
        case Some(frontend) => OptionT.liftF(wsb.build(wsPipe(frontend, req.uri.path.renderString)))
        case None           => OptionT.none

  def multiEntrypoint(
      host: Host,
      port: Port,
      frontends: ResolvedFrontends,
      parserMode: ParserMode
  ): Resource[IO, Server] =
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpWebSocketApp { wsb =>
        (routes(frontends.http, parserMode) <+> wsRoutes(frontends.ws, parserMode, wsb)).orNotFound
      }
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
      case GET -> Root / "admin" / "probes" / "health"  => health(remote.healthCheck.get)
      case GET -> Root / "admin" / "flowchart"          => flowchart(remote)
    }
  }

  def multiAdminRoutes(frontends: Map[Uri.Path, Frontend]): HttpRoutes[IO] = {
    val rootCheck: Check = Check.anyOf(frontends.values.map(_.remote.healthCheck))

    val rootAdmin = HttpRoutes.of[IO] {
      case GET -> Root / "admin" / "probes" / "healthz" => Ok()
      case GET -> Root / "admin" / "probes" / "health"  => health(rootCheck.get)
    }

    def adminForFrontend(path: Uri.Path, frontend: Frontend): HttpRoutes[IO] =
      HttpRoutes.of[IO] {
        case GET -> `path` / "admin" / "probes" / "healthz" => Ok()
        case GET -> `path` / "admin" / "probes" / "health"  => health(frontend.remote.healthCheck.get)
        case GET -> `path` / "admin" / "flowchart"          => flowchart(frontend.remote)
      }

    frontends.map(adminForFrontend).foldLeft(rootAdmin)(_ <+> _)
  }

  def multiAdmin(host: Host, port: Port, frontends: ResolvedFrontends): Resource[IO, Server] =
    val app = multiAdminRoutes(frontends.admin).orNotFound
    EmberServerBuilder
      .default[IO]
      .withHost(host)
      .withPort(port)
      .withHttpApp(app)
      .build
}
