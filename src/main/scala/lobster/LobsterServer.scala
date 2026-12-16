// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.Kleisli
import cats.data.OptionT
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.SyncIO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import fs2.io.net.SocketOption
import io.circe.Json
import io.circe.JsonObject
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicBoolean
import lobster.*
import lobster.circe.given
import lobster.mermaid.Flowchart
import org.http4s.*
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.`Content-Type`
import org.http4s.server.Server
import org.http4s.server.websocket.WebSocketBuilder2
import org.http4s.websocket.WebSocketFrame
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Meter
import org.typelevel.vault.Key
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

  private inline def isDebugEnabled: Boolean =
    scribe.Logger.root.includes(scribe.Level.Debug)

  private inline def debugIO(inline msg: => StructuredLog): IO[Unit] =
    if isDebugEnabled then debug(msg) else IO.unit

  private def withUserAgent(userAgent: UserAgent)(message: String): StructuredLog =
    StructuredLog(message, userAgent.logFields)

  // Shows the raw value of unlisted clients, to complete the `userAgents` config.
  private def logUnlistedUserAgent(headers: Headers, userAgent: UserAgent): IO[Unit] =
    if userAgent == UserAgent.Other then
      debugIO(withUserAgent(userAgent)(s"Unlisted User-Agent: ${UserAgent.raw(headers).getOrElse("")}"))
    else IO.unit

  private inline def logRequestBody(
      inline log: StructuredLog => IO[Unit]
  )(uri: String, body: RequestBody, userAgent: UserAgent): IO[Unit] =
    body.values.traverse_ : request =>
      import request.*
      val line = s"[${body.fingerprint}] --> $uri $method id=$id params=${params.fold("")(_.noSpaces)})"
      log(withUserAgent(userAgent)(line))

  private def logRequestBodyDebug(uri: String, body: RequestBody, userAgent: UserAgent): IO[Unit] =
    if isDebugEnabled then logRequestBody(debug(_))(uri, body, userAgent)
    else IO.unit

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
      errorCode: Option[Int],
      errorMessage: Option[String],
      userAgent: UserAgent
  ): IO[Unit] =
    warn(
      withUserAgent(userAgent)(
        s"[${body.fingerprint}] --> $uri ${req.method.value} id=${req.id.show} params=${req.params.fold("")(_.noSpaces)})"
      )
    ) *>
      warn(
        StructuredLog(
          message =
            s"[${body.fingerprint}] <-x $uri ${req.method.value} id=${req.id.show} RPC error from node: ${errorMessage.getOrElse("unknown")}",
          extra = UserAgent
            .logFields(userAgent)
            .deepMerge(
              JsonObject(
                "rpc.method"       -> req.method.value.asJson,
                "rpc.errorCode"    -> errorCode.asJson,
                "rpc.errorMessage" -> errorMessage.asJson
              )
            )
        )
      )

  // Invariant: when DEBUG is off, only `ResponseFrame.ErrorBodyEnd` can log (WARN).
  // `tapLogResponseChunk` relies on this to skip per-frame IO allocation on the happy path.
  private def logResponse(
      uri: String,
      rpcReq: RPCRequest,
      logMethodPattern: Option[Regex],
      userAgent: UserAgent
  ): ResponseFrame => IO[Unit] =
    val body = rpcReq.body.parsed
    {
      case ResponseFrame.BodyEnd(_, Some(ctx), _) =>
        debugIO(withUserAgent(userAgent)(s"[${body.fingerprint}] <-- $uri ${ctx.value}"))
      case ResponseFrame.BodyEnd(_, None, _) =>
        debugIO(withUserAgent(userAgent)(s"[${body.fingerprint}] <-- $uri (id unknown)"))
      case ResponseFrame.ErrorBodyEnd(_, ctx, ErrorContext(ErrorSource.Node, code, message)) =>
        val id = ctx.map(_.value).getOrElse(RequestID.Num(0))
        if logMethodPattern.isDefined then
          rpcReq.byID.get(id) match
            case Some(req) if logMethodPattern.exists(_.findFirstIn(req.method.value).isDefined) =>
              logNodeRpcError(uri, body, req, code, message, userAgent)
            case _ =>
              debugIO(withUserAgent(userAgent)(s"[${body.fingerprint}] <-x $uri id=${id.show} RPC error from backend"))
        else debugIO(withUserAgent(userAgent)(s"[${body.fingerprint}] <-x $uri id=${id.show} RPC error from backend"))
      case ResponseFrame.ErrorBodyEnd(_, ctx, ErrorContext(ErrorSource.EmptyResult, _, _)) =>
        val id = ctx.map(_.value).getOrElse(RequestID.Num(0))
        debugIO(withUserAgent(userAgent)(s"[${body.fingerprint}] <-x $uri id=${id.show} empty result from backend"))
      case ResponseFrame.ErrorBodyEnd(_, ctx, ErrorContext(ErrorSource.UpstreamHttp(status, msg), _, _)) =>
        val id = ctx.map(_.value).getOrElse(RequestID.Num(0))
        warn(
          withUserAgent(userAgent)(
            s"[${body.fingerprint}] <-x $uri id=${id.show} HTTP $status from backend: $msg"
          )
        )
      case ResponseFrame.ErrorBodyEnd(_, ctx, ErrorContext(ErrorSource.Transport(msg), _, _)) =>
        val id = ctx.map(_.value).getOrElse(RequestID.Num(0))
        warn(
          withUserAgent(userAgent)(s"[${body.fingerprint}] <-x $uri id=${id.show} transport error: $msg")
        )
      case ResponseFrame.ErrorBodyEnd(_, ctx, ErrorContext(ErrorSource.Lobster(msg), _, _)) =>
        val id = ctx.map(_.value).getOrElse(RequestID.Num(0))
        warn(
          withUserAgent(userAgent)(s"[${body.fingerprint}] <-x $uri id=${id.show} RPC error (lobster internal): $msg")
        )
      // A refusal is a decision of the configuration, not a failure: never a WARN, whatever `logRpcError`.
      case ResponseFrame.ErrorBodyEnd(_, ctx, ErrorContext(ErrorSource.Policy, _, _)) =>
        val id = ctx.map(_.value).getOrElse(RequestID.Num(0))
        debugIO(
          withUserAgent(userAgent)(s"[${body.fingerprint}] <-x $uri id=${id.show} method refused by the configuration")
        )
      case _ => IO.unit
    }

  private def tapLogResponseChunk(
      uri: String,
      rpcReq: RPCRequest,
      logMethodPattern: Option[Regex],
      userAgent: UserAgent
  ): Pipe[IO, ResponseFrame, ResponseFrame] =
    _.chunks
      .evalTap { chunk =>
        if isDebugEnabled || chunk.exists(_.isInstanceOf[ResponseFrame.ErrorBodyEnd]) then
          chunk.traverse_(logResponse(uri, rpcReq, logMethodPattern, userAgent))
        else IO.unit
      }
      .unchunks

  private def logBodyCompleted(uri: String, body: RequestBody, userAgent: UserAgent): Resource.ExitCase => IO[Unit] =
    case Resource.ExitCase.Succeeded =>
      debugIO(withUserAgent(userAgent)(s"[${body.fingerprint}] <-- $uri Done: Succeeded"))

    case Resource.ExitCase.Canceled =>
      logRequestBodyWarn(uri, body, userAgent) *>
        warn(withUserAgent(userAgent)(s"[${body.fingerprint}] <-- $uri Done: Canceled"))

    case Resource.ExitCase.Errored(error) =>
      logRequestBodyWarn(uri, body, userAgent) *>
        warn(
          withUserAgent(userAgent)(s"[${body.fingerprint}] <-- $uri Done: Errored (${error.getMessage})"),
          error
        )

  // Answers each request id not answered yet with an error. When every id is answered, the
  // response is complete: the error is only logged.
  private def onErrorEmitFailure(uri: String, body: RequestBody, userAgent: UserAgent, answered: Set[RequestID])(
      error: Throwable
  ): Stream[IO, ResponseFrame] =
    val pending = body.toList.map(_.id).filterNot(answered)
    Stream.exec(
      warn(
        withUserAgent(userAgent)(
          s"[${body.fingerprint}] [!] Unexpected exception while streaming response from $uri (${pending.size} ids not answered)"
        ),
        error
      )
    ) ++ Stream
      .eval(IO.delay {
        Json.obj(
          "fingerprint" -> Json.fromString(body.fingerprint),
          "message"     -> Json.fromString(Option(error.getMessage).getOrElse(error.getClass.getSimpleName)),
          "stack"       -> Json.fromValues(error.getStackTrace.take(10).map(t => Json.fromString(t.toString)))
        )
      })
      .flatMap { details =>
        val failure = JrpcErrors.internalError(error.getClass.getName, Some(details))
        Stream.emits(pending).map(ResponseFrame.lobsterErrorResponse(_, failure))
      }

  private val jsonBytesEncoder = EntityEncoder
    .streamEncoder[IO, Chunk[Byte]]
    .withContentType(`Content-Type`(MediaType.application.json))

  // Attached to deferred-header responses so Ember's `onWriteFailure` still releases the upstream
  // fs2 scope if writing the HTTP status/headers fails (e.g. Broken pipe) before `body` is pulled.
  private[lobster] val ReleaseScopeKey: Key[Resource.ExitCase => IO[Unit]] =
    Key.newKey[SyncIO, Resource.ExitCase => IO[Unit]].unsafeRunSync()

  /**
   * Pulls the first chunk of `stream` before returning the remaining `Stream`, keeping upstream
   * fs2 scopes (such as HTTP client connection permits) open until the returned stream finishes or
   * is canceled.
   *
   * This prevents Ember from flushing `HTTP/1.1 200 OK` headers before the upstream has produced
   * any bytes: if a front proxy times out while waiting, it can still return a proper 504 instead
   * of truncating an already-started 200 response with an empty body.
   *
   * Note: because `tail` runs under Ember's root scope while child scopes opened during `uncons1`
   * belong to the `compile.resource` root scope, any intermediate `CloseScope` for those initial
   * child scopes is deferred until the returned stream finalizes (single release, no double-close).
   */
  private[lobster] def pullFirstChunk(
      stream: Stream[IO, Chunk[Byte]]
  ): IO[(Stream[IO, Chunk[Byte]], Resource.ExitCase => IO[Unit])] =
    IO.uncancelable { poll =>
      poll(
        stream.pull.uncons1
          .flatMap(Pull.output1)
          .streamNoScope
          .compile
          .resource
          .lastOrError
          .allocatedCase
      ).flatMap {
        case (None, release) =>
          release(Resource.ExitCase.Succeeded).as((Stream.empty, _ => IO.unit))
        case (Some((head, tail)), release) =>
          val released                                   = new AtomicBoolean(false)
          val releaseOnce: Resource.ExitCase => IO[Unit] =
            ec => IO.defer(if released.compareAndSet(false, true) then release(ec) else IO.unit)
          IO.pure(((Stream.emit(head) ++ tail).onFinalizeCase(releaseOnce), releaseOnce))
      }
    }

  /**
   * Defers returning `200 OK` until the first chunk is ready and attaches `ReleaseScopeKey` so
   * `EmberServerBuilder.withOnWriteFailure` releases the upstream scope if writing headers fails.
   *
   * Callers mounting `routes`/`branch` must wire `withOnWriteFailure` to `ReleaseScopeKey` (as
   * `multiEntrypoint` does) and must not wrap them in cancellation-based middleware (e.g.
   * `Timeout`) without releasing `ReleaseScopeKey` on cancel.
   */
  private[lobster] def deferOkResponse(stream: Stream[IO, Chunk[Byte]]): IO[Response[IO]] =
    pullFirstChunk(stream).map { (deferredBody, releaseOnce) =>
      Response[IO](Status.Ok)
        .withEntity(deferredBody)(using jsonBytesEncoder)
        .withAttribute(ReleaseScopeKey, releaseOnce)
    }

  def routes(
      frontends: Map[Uri.Path, Frontend],
      parserMode: ParserMode,
      maxBatchSize: Int,
      oversizedBatchInstruments: OversizedBatchInstruments,
      userAgents: UserAgent.Matcher,
      requestIdMode: RequestIdMode = RequestIdMode.PreserveType
  ): HttpRoutes[IO] =
    val dispatch =
      frontends.view
        .mapValues(frontend =>
          branch(frontend, parserMode, maxBatchSize, oversizedBatchInstruments, userAgents, requestIdMode)
        )
        .toMap
    Kleisli: req =>
      dispatch.get(req.uri.path) match
        case Some(route) => route(req)
        case None        => OptionT.none

  private def isWsUpgrade(req: Request[IO]): Boolean =
    req.headers
      .get[org.http4s.headers.Upgrade]
      .exists(_.values.exists(_.name.toString.equalsIgnoreCase("websocket")))

  private def rawRequestBodyDecoder(using ParserMode, RequestIdMode): EntityDecoder[IO, WireBody] =
    EntityDecoder.decodeBy(MediaType.application.json) { msg =>
      DecodeResult(
        msg.body.compile.to(scodec.bits.ByteVector).map { raw =>
          io.circe.jawn
            .parseByteBuffer(raw.toByteBuffer)
            .flatMap(_.as[RequestBody])
            .map { parsed =>
              summon[RequestIdMode] match
                case RequestIdMode.PreserveType        => WireBody.Raw(parsed, raw)
                case RequestIdMode.CoerceNumericString => WireBody.Built(parsed)
            }
            .leftMap(e => InvalidMessageBodyFailure(e.getMessage, Some(e)))
        }
      )
    }

  def branch(
      frontend: Frontend,
      parserMode: ParserMode,
      maxBatchSize: Int = 100,
      oversizedBatchInstruments: OversizedBatchInstruments = OversizedBatchInstruments.noop,
      userAgents: UserAgent.Matcher = UserAgent.Matcher.empty,
      requestIdMode: RequestIdMode = RequestIdMode.PreserveType
  ): HttpRoutes[IO] =
    given ParserMode                                  = parserMode
    given RequestIdMode                               = requestIdMode
    given requestDecoder: EntityDecoder[IO, WireBody] = rawRequestBodyDecoder
    HttpRoutes.of[IO] {
      case req if !isWsUpgrade(req) =>
        val userAgent = userAgents.fromHeaders(req.headers)
        logUnlistedUserAgent(req.headers, userAgent) *> req
          .as[WireBody]
          .attempt
          .flatMap {
            // Catch decoding errors for RequestBody and return a Bad Request empty response
            case Left(e) =>
              warn(
                withUserAgent(userAgent)(
                  s"[HTTP] ${req.method} ${req.uri.path.renderString} → 400: ${e.getClass.getSimpleName}: ${e.getMessage}"
                )
              ) *>
                Response[IO](Status.BadRequest).withEmptyBody.pure
            case Right(wireBody) =>
              val request = wireBody.parsed
              val uri     = req.uri.renderString

              if request.values.size > maxBatchSize then
                (logOversizedBatchWarn(uri, request, maxBatchSize, userAgent) *>
                  oversizedBatchInstruments.recordRejected(request, userAgent)).as(
                  Response[IO](Status.PayloadTooLarge).withEmptyBody
                )
              else
                val rpcReq = RPCRequest(wireBody, req.params, userAgent)
                val body   = frontend
                  .remote(rpcReq)
                  .through(tapLogResponseChunk(uri, rpcReq, frontend.logMethodPattern, userAgent))
                  .through(
                    streams
                      .recoverBetweenObjects((e, answered) => onErrorEmitFailure(uri, request, userAgent, answered)(e))
                  )
                  .through(streams.encode(request.shape))
                  .onFinalizeCase(logBodyCompleted(uri, request, userAgent))
                logRequestBodyDebug(uri, request, userAgent) *>
                  deferOkResponse(body)
          }
    }

  private def wsError(error: JrpcError): Stream[IO, WebSocketFrame] =
    Stream.emit(WebSocketFrame.Text(ResponseFrame.lobsterErrorResponse(RequestID.Num(0), error).bytes.toByteVector))

  private enum ClientMessage:
    case Request(body: RequestBody)
    case Notification(method: String)
    case Invalid(error: JrpcError)

  // A message with a `method` and no `id` is a JSON-RPC notification: a node does not answer it
  // (for example the `ping` that @solana/web3.js sends every 5 s), so neither does Lobster.
  private def decodeWsFrame(frame: WebSocketFrame.Text)(using ParserMode, RequestIdMode): ClientMessage =
    io.circe.jawn.parseByteBuffer(frame.data.toByteBuffer) match
      case Left(_)     => ClientMessage.Invalid(JrpcErrors.parseError("Parse error"))
      case Right(json) =>
        json.asObject.filterNot(_.contains("id")).flatMap(_("method")).flatMap(_.asString) match
          case Some(method) => ClientMessage.Notification(method)
          case None         =>
            json
              .as[RequestBody]
              .fold(
                e => ClientMessage.Invalid(JrpcErrors.invalidRequest(s"Invalid Request: ${e.getMessage}")),
                ClientMessage.Request(_)
              )

  private[lobster] val wsFragmentSize = 32 * 1024

  // Cuts the encoded response into fragments of one message, of at most `wsFragmentSize` bytes:
  // Text, then Continuation frames. A large chunk (a cache hit) is cut too.
  private[lobster] val wsMessage: Pipe[IO, Chunk[Byte], WebSocketFrame] =
    def fragment(bytes: Chunk[Byte], first: Boolean, last: Boolean): WebSocketFrame =
      if first then WebSocketFrame.Text(bytes.toByteVector, last)
      else WebSocketFrame.Continuation(bytes.toByteVector, last)

    def go(s: Stream[IO, Chunk[Byte]], held: Chunk[Byte], first: Boolean): Pull[IO, WebSocketFrame, Unit] =
      s.pull.uncons1.flatMap {
        case Some((next, rest)) => Pull.output1(fragment(held, first, last = false)) >> go(rest, next, first = false)
        case None               => Pull.output1(fragment(held, first, last = true))
      }

    chunks =>
      chunks
        .flatMap(Stream.chunk)
        .chunkN(wsFragmentSize)
        .pull
        .uncons1
        .flatMap {
          case Some((head, rest)) => go(rest, head, first = true)
          case None               => Pull.done
        }
        .stream

  // One text message holds one JSON-RPC request; the answer goes back as one message, streamed in fragments.
  // Batches are rejected: a batch can wait on several upstream sockets, and a message that holds the
  // client connection while it waits for one socket can block the notification that this socket must write first.
  private def onWsRequest(
      frontend: Frontend,
      path: String,
      metadata: Map[String, String],
      userAgent: UserAgent,
      session: WsSession
  )(frame: WebSocketFrame.Text)(using ParserMode, RequestIdMode): IO[Unit] =
    val output = session.output
    decodeWsFrame(frame) match
      case ClientMessage.Invalid(error) => output.send(wsError(error))

      case ClientMessage.Notification(method) =>
        debug(withUserAgent(userAgent)(s"[WS] $path notification $method dropped"))

      case ClientMessage.Request(body) if body.shape == Shape.Multiple =>
        output.send(wsError(JrpcErrors.invalidRequest("Invalid Request: batches are not supported on WebSocket")))

      case ClientMessage.Request(body) =>
        Deferred[IO, Unit].flatMap { written =>
          val rpcReq   = RPCRequest(WireBody.Built(body), metadata, userAgent, Transport.Ws(session, written))
          val response = frontend
            .remote(rpcReq)
            .through(tapLogResponseChunk(path, rpcReq, frontend.logMethodPattern, userAgent))
            .through(streams.encode(Shape.Single))
            .through(wsMessage)
          val failure = (e: Throwable) =>
            output.send(
              onErrorEmitFailure(path, body, userAgent, Set.empty)(e).map(f =>
                WebSocketFrame.Text(f.bytes.toByteVector)
              )
            )
          logRequestBodyDebug(path, body, userAgent) *>
            output.send(response).handleErrorWith(failure).guarantee(written.complete(()).void)
        }

  def wsPipe(
      frontend: Frontend,
      path: String,
      metadata: Map[String, String],
      userAgent: UserAgent,
      clients: WsClients
  )(using ParserMode, RequestIdMode): Pipe[IO, WebSocketFrame, WebSocketFrame] =
    inbound =>
      Stream.resource(clients.connect(userAgent)).flatMap {
        case None =>
          Stream.exec(warn(withUserAgent(userAgent)(s"[WS] $path rejected: too many clients"))) ++
            Stream.fromEither[IO](WebSocketFrame.Close(WsCloseCode.TryAgainLater, "too many clients"))
        case Some(session) =>
          val handle   = onWsRequest(frontend, path, metadata, userAgent, session)
          val requests = inbound
            .collect { case text: WebSocketFrame.Text => text }
            .parEvalMapUnordered(clients.maxInFlightPerClient)(handle)
          session.output.frames.mergeHaltBoth(requests.drain)
      }

  def wsRoutes(
      frontends: Map[Uri.Path, Frontend],
      parserMode: ParserMode,
      clients: WsClients,
      wsb: WebSocketBuilder2[IO],
      userAgents: UserAgent.Matcher,
      requestIdMode: RequestIdMode = RequestIdMode.PreserveType
  ): HttpRoutes[IO] =
    given ParserMode    = parserMode
    given RequestIdMode = requestIdMode
    Kleisli: req =>
      frontends.get(req.uri.path) match
        case Some(frontend) =>
          val path      = req.uri.path.renderString
          val userAgent = userAgents.fromHeaders(req.headers)
          val pipe      =
            wsPipe(frontend, path, req.params, userAgent, clients)
          OptionT.liftF(
            logUnlistedUserAgent(req.headers, userAgent) *>
              debug(withUserAgent(userAgent)(s"[WS] upgrade $path")) *>
              wsb.build(pipe)
          )
        case None => OptionT.none

  def multiEntrypoint(
      host: Host,
      port: Port,
      frontends: ResolvedFrontends,
      parserMode: ParserMode,
      meter: Meter[IO],
      maxBatchSize: Int = 100,
      maxWsClients: Int = 10_000,
      maxWsInFlightPerClient: Int = 64,
      userAgents: UserAgent.Matcher = UserAgent.Matcher.empty,
      requestIdMode: RequestIdMode = RequestIdMode.PreserveType
  ): Resource[IO, Server] =
    for
      oversizedBatchInstruments <- Resource.eval(OversizedBatchInstruments.init(meter))
      clients                   <- WsClients.make(meter, maxWsClients, maxWsInFlightPerClient)
      server                    <- EmberServerBuilder
        .default[IO]
        .withHost(host)
        .withPort(port)
        .withAdditionalSocketOptions(List(SocketOption.noDelay(true)))
        .withOnWriteFailure { (_, resp, err) =>
          resp.attributes.lookup(ReleaseScopeKey).fold(IO.unit)(_(Resource.ExitCase.Errored(err)))
        }
        .withHttpWebSocketApp { wsb =>
          (routes(frontends.http, parserMode, maxBatchSize, oversizedBatchInstruments, userAgents, requestIdMode) <+>
            wsRoutes(frontends.ws, parserMode, clients, wsb, userAgents, requestIdMode)).orNotFound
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
      .withAdditionalSocketOptions(List(SocketOption.noDelay(true)))
      .withHttpApp(app)
      .build
}
