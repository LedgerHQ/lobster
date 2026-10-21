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
import org.http4s.server.Server
import org.http4s.server.websocket.WebSocketBuilder2
import org.http4s.websocket.WebSocketFrame
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Meter
import scala.io.Source
import scala.util.matching.Regex
import scribe.cats.io.*

case class OversizedBatchInstruments(rejected: Counter[IO, Long]):
  def recordRejected(body: RequestBody, userAgent: UserAgent = UserAgent.Unknown): IO[Unit] =
    Instruments.addByMethod(rejected, body.toList, Seq(userAgent.attribute))

object OversizedBatchInstruments:
  def init(meter: Meter[IO]): IO[OversizedBatchInstruments] =
    meter
      .counter[Long]("lobster_incoming_batch_rejected_number")
      .withDescription("Number of JSON-RPC calls in incoming batches rejected for exceeding the maximum batch size")
      .withUnit("{request}")
      .create
      .map(OversizedBatchInstruments(_))

  def noop: OversizedBatchInstruments = OversizedBatchInstruments(Counter.noop[IO, Long])

object LobsterServer {

  private def withUserAgent(userAgent: UserAgent)(message: String): StructuredLog =
    StructuredLog(message, userAgent.logFields)

  // Temporary: shows the raw value of unlisted clients, to complete the list in `UserAgent`.
  private def logUnlistedUserAgent(headers: Headers, userAgent: UserAgent): IO[Unit] =
    IO.whenA(userAgent == UserAgent.Other)(
      debug(withUserAgent(userAgent)(s"Unlisted User-Agent: ${UserAgent.raw(headers).getOrElse("")}"))
    )

  private inline def logRequestBody(
      inline log: StructuredLog => IO[Unit]
  )(uri: String, body: RequestBody, userAgent: UserAgent): IO[Unit] =
    body.values.traverse_ : request =>
      import request.*
      val line = s"[${body.fingerprint}] --> $uri $method id=$id params=${params.fold("")(_.noSpaces)})"
      log(withUserAgent(userAgent)(line))

  private def logRequestBodyDebug(uri: String, body: RequestBody, userAgent: UserAgent): IO[Unit] =
    logRequestBody(debug(_))(uri, body, userAgent)

  private def logRequestBodyWarn(uri: String, body: RequestBody, userAgent: UserAgent): IO[Unit] =
    logRequestBody(warn(_))(uri, body, userAgent)

  private def logOversizedBatchWarn(uri: String, body: RequestBody, maxBatchSize: Int, userAgent: UserAgent): IO[Unit] =
    val methods = body.values.toList.map(_.method.value).distinct.mkString(",")
    warn(
      withUserAgent(userAgent)(
        s"[${body.fingerprint}] --> $uri Rejected: batch size ${body.values.size} exceeds limit of $maxBatchSize (methods=$methods)"
      )
    )

  private def logNodeRpcError(
      uri: String,
      body: RequestBody,
      req: WireRequest,
      raw: Chunk[Byte],
      userAgent: UserAgent
  ): IO[Unit] =
    val rpcError = lobster.circe.decodeRpcError(raw)
    warn(
      withUserAgent(userAgent)(
        s"[${body.fingerprint}] --> $uri ${req.method.value} id=${req.id.show} params=${req.params.fold("")(_.noSpaces)})"
      )
    ) *>
      warn(
        StructuredLog(
          message =
            s"[${body.fingerprint}] <-x $uri ${req.method.value} id=${req.id.show} RPC error from node: ${rpcError.map(_.message).getOrElse("unknown")}",
          extra = UserAgent
            .logFields(userAgent)
            .deepMerge(
              JsonObject(
                "rpc.method"       -> req.method.value.asJson,
                "rpc.errorCode"    -> rpcError.map(_.code).asJson,
                "rpc.errorMessage" -> rpcError.map(_.message).asJson
              )
            )
        )
      )

  private def logResponse(
      uri: String,
      body: RequestBody,
      byID: Map[RequestID, WireRequest],
      logMethodPattern: Option[Regex],
      userAgent: UserAgent
  ): ResponseFrame => IO[Unit] =
    val log = withUserAgent(userAgent)
    {
      case ResponseFrame.BodyEnd(_, Some(ctx), _) => debug(log(s"[${body.fingerprint}] <-- $uri ${ctx.value}"))
      case ResponseFrame.BodyEnd(_, None, _)      => debug(log(s"[${body.fingerprint}] <-- $uri (id unknown)"))
      case ResponseFrame.Error(id, raw, None)     =>
        byID.get(id) match
          case Some(req) if logMethodPattern.exists(_.findFirstIn(req.method.value).isDefined) =>
            logNodeRpcError(uri, body, req, raw, userAgent)
          case _ =>
            debug(log(s"[${body.fingerprint}] <-x $uri id=${id.show} RPC error from backend"))
      case ResponseFrame.Error(id, _, Some(msg)) =>
        warn(log(s"[${body.fingerprint}] <-x $uri id=${id.show} RPC error (lobster internal): $msg"))
      case _ => IO.unit
    }

  private def logBodyCompleted(uri: String, body: RequestBody, userAgent: UserAgent): Resource.ExitCase => IO[Unit] =
    case Resource.ExitCase.Succeeded =>
      debug(withUserAgent(userAgent)(s"[${body.fingerprint}] <-- $uri Done: Succeeded"))

    case Resource.ExitCase.Canceled =>
      logRequestBodyWarn(uri, body, userAgent) *>
        warn(withUserAgent(userAgent)(s"[${body.fingerprint}] <-- $uri Done: Canceled"))

    case Resource.ExitCase.Errored(error) =>
      logRequestBodyWarn(uri, body, userAgent) *>
        warn(
          withUserAgent(userAgent)(s"[${body.fingerprint}] <-- $uri Done: Errored (${error.getMessage})"),
          error
        )

  private def onErrorEmitFailure(uri: String, body: RequestBody, userAgent: UserAgent)(
      error: Throwable
  ): Stream[IO, ResponseFrame] =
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
          error = JrpcErrors.internalError(errorName, Some(details))
        )
      }.flatTap(_ =>
        warn(
          withUserAgent(userAgent)(
            s"[${body.fingerprint}] [!] Unexpected exception while streaming response from $uri"
          ),
          error
        )
      )
    }

  private val jsonBytesEncoder = EntityEncoder
    .streamEncoder[IO, Chunk[Byte]]
    .withContentType(`Content-Type`(MediaType.application.json))

  def routes(
      frontends: Map[Uri.Path, Frontend],
      parserMode: ParserMode,
      maxBatchSize: Int,
      oversizedBatchInstruments: OversizedBatchInstruments
  ): HttpRoutes[IO] =
    val dispatch =
      frontends.view.mapValues(frontend => branch(frontend, parserMode, maxBatchSize, oversizedBatchInstruments)).toMap
    Kleisli: req =>
      dispatch.get(req.uri.path) match
        case Some(route) => route(req)
        case None        => OptionT.none

  private def isWsUpgrade(req: Request[IO]): Boolean =
    req.headers
      .get[org.http4s.headers.Upgrade]
      .exists(_.values.exists(_.name.toString.equalsIgnoreCase("websocket")))

  def branch(
      frontend: Frontend,
      parserMode: ParserMode,
      maxBatchSize: Int = 100,
      oversizedBatchInstruments: OversizedBatchInstruments = OversizedBatchInstruments.noop
  ): HttpRoutes[IO] =
    HttpRoutes.of[IO] {
      case req if !isWsUpgrade(req) =>
        given ParserMode = parserMode
        val userAgent    = UserAgent.fromHeaders(req.headers)
        logUnlistedUserAgent(req.headers, userAgent) *> req
          .as[RequestBody]
          .flatMap { request =>
            val uri = req.uri.renderString

            if request.values.size > maxBatchSize then
              (logOversizedBatchWarn(uri, request, maxBatchSize, userAgent) *>
                oversizedBatchInstruments.recordRejected(request, userAgent)).as(
                Response[IO](Status.PayloadTooLarge).withEmptyBody
              )
            else
              val rpcReq = RPCRequest(request, req.params, userAgent)
              val body   = frontend
                .remote(rpcReq)
                .evalTap(logResponse(uri, request, rpcReq.byID, frontend.logMethodPattern, userAgent))
                .handleErrorWith(onErrorEmitFailure(uri, request, userAgent))
                .through(streams.encode(request.shape))
                .prefetch
                .onFinalizeCase(logBodyCompleted(uri, request, userAgent))
              logRequestBodyDebug(uri, request, userAgent).as(
                Response[IO](Status.Ok).withEntity(body)(using jsonBytesEncoder)
              )
          }
          // Catch decoding errors for RequestBody and return a Bad Request empty response
          .handleErrorWith { e =>
            val hint =
              if isWsUpgrade(req) then " [WS upgrade intercepted by HTTP route — check frontend path config]" else ""
            warn(
              withUserAgent(userAgent)(
                s"[HTTP] ${req.method} ${req.uri.path.renderString} → 400: ${e.getClass.getSimpleName}: ${e.getMessage}$hint"
              )
            ) *>
              Response[IO](Status.BadRequest).withEmptyBody.pure
          }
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

  private def rejectFrame(error: JrpcError): ResponseFrame =
    ResponseFrame.lobsterErrorResponse(RequestID.Num(0), error)

  private def parseWsFrame(str: String)(using ParserMode): Either[ResponseFrame, RequestBody] =
    io.circe.parser.parse(str) match
      case Left(_)                     => Left(rejectFrame(JrpcErrors.parseError("Parse error")))
      case Right(json) if json.isArray =>
        Left(rejectFrame(JrpcErrors.invalidRequest("Invalid Request: batches are not supported on WebSocket")))
      case Right(json) =>
        json.as[RequestBody] match
          case Right(body) => Right(body)
          case Left(err)   => Left(rejectFrame(JrpcErrors.invalidRequest(s"Invalid Request: ${err.getMessage}")))

  def wsPipe(frontend: Frontend, path: String, userAgent: UserAgent = UserAgent.Unknown)(using
      ParserMode
  ): Pipe[IO, WebSocketFrame, WebSocketFrame] =
    inbound =>
      inbound
        .collect { case t: WebSocketFrame.Text => t.str }
        .map { str =>
          parseWsFrame(str) match
            case Left(err)   => Stream.emit(err).through(framesToWsText)
            case Right(body) =>
              val rpcReq = RPCRequest(body, Map.empty, userAgent)
              (Stream.exec(logRequestBodyDebug(path, body, userAgent)) ++
                frontend
                  .remote(rpcReq)
                  .evalTap(logResponse(path, body, rpcReq.byID, frontend.logMethodPattern, userAgent))
                  .handleErrorWith(onErrorEmitFailure(path, body, userAgent)))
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
        case Some(frontend) =>
          val userAgent = UserAgent.fromHeaders(req.headers)
          OptionT.liftF(
            logUnlistedUserAgent(req.headers, userAgent) *>
              info(withUserAgent(userAgent)(s"[WS] upgrade ${req.uri.path.renderString}")) *>
              wsb
                .build(wsPipe(frontend, req.uri.path.renderString, userAgent))
                .handleErrorWith(e =>
                  warn(
                    withUserAgent(userAgent)(
                      s"[WS] upgrade failed for ${req.uri.path.renderString}: ${e.getClass.getSimpleName}: ${e.getMessage}"
                    ),
                    e
                  ) *> IO.raiseError(e)
                )
          )
        case None => OptionT.none

  def multiEntrypoint(
      host: Host,
      port: Port,
      frontends: ResolvedFrontends,
      parserMode: ParserMode,
      meter: Meter[IO],
      maxBatchSize: Int = 100
  ): Resource[IO, Server] =
    for
      oversizedBatchInstruments <- Resource.eval(OversizedBatchInstruments.init(meter))
      server                    <- EmberServerBuilder
        .default[IO]
        .withHost(host)
        .withPort(port)
        .withHttpWebSocketApp { wsb =>
          (routes(frontends.http, parserMode, maxBatchSize, oversizedBatchInstruments) <+> wsRoutes(
            frontends.ws,
            parserMode,
            wsb
          )).orNotFound
        }
        .build
    yield server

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
