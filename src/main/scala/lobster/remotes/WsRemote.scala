// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.*
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import fs2.concurrent.Channel
import io.circe.Printer
import io.circe.syntax.*
import java.nio.charset.StandardCharsets.UTF_8
import lobster.circe.given
import lobster.scanner.JsonTokenReader
import lobster.scanner.NonBlockingJsonScanner
import lobster.scanner.NonBlockingJsonScanner.Acc
import lobster.scanner.NonBlockingJsonScanner.CutResult
import lobster.scanner.NonBlockingJsonScanner.ResultState
import org.http4s.client.websocket.WSClient
import org.http4s.client.websocket.WSConnection
import org.http4s.client.websocket.WSFrame
import org.http4s.client.websocket.WSRequest
import org.http4s.websocket.WebSocketFrame
import scala.concurrent.duration.*
import scodec.bits.ByteVector
import scribe.cats.io.*
import tools.jackson.core.JsonToken

/**
 * The kind of a message received from a WebSocket upstream.
 */
private[lobster] enum WsInbound:
  /**
   * A response; `id` holds the `"id":value` byte range relative to the start of the object.
   */
  case Response(id: IDContext.Found)

  /**
   * Message pushed by the node, for example a subscription notification.
   */
  case Notification

  case Invalid(reason: String)

/**
 * Finds the kind of a message from its first fragments, with the scanner of the HTTP
 * responses plus the `method` member. The scan stops as soon as the kind is known.
 */
private[lobster] object WsInbound:

  private def wsMember(
      acc: Acc,
      key: String,
      valueType: JsonToken,
      valueReader: JsonTokenReader,
      from: Int,
      to: Int
  ): Acc =
    if key == "method" then acc.copy(method = true)
    else lobster.response.streams.responseMember(acc, key, valueType, valueReader, from, to)

  // A response needs its id and its outcome, because `method` can come after the id.
  private def kind(acc: Acc): Option[WsInbound] =
    if acc.method then Some(Notification)
    else
      acc.id match
        case ctx: IDContext.Found if acc.resultState != ResultState.Absent || acc.errorNonNull => Some(Response(ctx))
        case _                                                                                 => None

  // The parser emits a string value only at its end. A response is thus routed as soon as its
  // `result` or `error` starts, so that a large string result is streamed instead of held.
  private def started(state: CutResult.Continue): Option[WsInbound] =
    val key = state.previousKey
    state.acc.id match
      case ctx: IDContext.Found if key.isDefined && (key.get == "result" || key.get == "error") => Some(Response(ctx))
      case _                                                                                    => None

  def session(): NonBlockingJsonScanner.ScanSession = NonBlockingJsonScanner.ScanSession(wsMember)

  /**
   * Feeds the next fragment. `Left` holds the scan state when more fragments are necessary.
   */
  def feed(
      session: NonBlockingJsonScanner.ScanSession,
      state: CutResult.Continue,
      fragment: Array[Byte],
      length: Int
  ): Either[CutResult.Continue, WsInbound] =
    session.feeder.feedInput(fragment, 0, length)
    session.computeCut(state) match
      case next: CutResult.Continue  => kind(next.acc).orElse(started(next)).toRight(next)
      case CutResult.Done(_, _, acc) =>
        val fallback = acc.id match
          case ctx: IDContext.Found => Response(ctx)
          case IDContext.Absent     => Invalid("message has no id")
        Right(kind(acc).getOrElse(fallback))
      case CutResult.Error(e)         => Right(Invalid(s"malformed JSON: ${e.getMessage}"))
      case _: CutResult.TopLevelArray => Right(Invalid("message is a JSON array"))

  /**
   * Kind of a whole message given in fragments, and the number of fragments read to find it.
   */
  def classify(fragments: List[Array[Byte]]): (WsInbound, Int) =
    val scan                                                                                = session()
    def go(state: CutResult.Continue, rest: List[Array[Byte]], read: Int): (WsInbound, Int) =
      rest match
        case Nil          => (Invalid("message is not a complete JSON object"), read)
        case head :: tail =>
          feed(scan, state, head, head.length) match
            case Right(found) => (found, read + 1)
            case Left(next)   => go(next, tail, read + 1)
    go(scan.initialState, fragments, 0)

/**
 * A fragment of an upstream message.
 */
final private case class Fragment(bytes: Array[Byte], last: Boolean, text: Boolean):
  def chunk: Chunk[Byte] = Chunk.array(bytes)

  def frame(first: Boolean): WebSocketFrame =
    val data = ByteVector.view(bytes)
    if !first then WebSocketFrame.Continuation(data, last)
    else if text then WebSocketFrame.Text(data, last)
    else WebSocketFrame.Binary(data, last)

/**
 * Where the reader puts the response of a request. The request creates it, so it can always close it.
 */
final private case class Inbox(
    clientId: RequestID,
    started: Deferred[IO, Either[JrpcError, Unit]],
    channel: Channel[IO, Chunk[Byte]],
    written: Option[Deferred[IO, Unit]]
)

// The node closed the socket, or sent nothing for `requestTimeout`, in the middle of a message.
final private case class UpstreamCut(reason: String) extends Exception(reason)

/**
 * One WebSocket connection to the node.
 *
 * Only the reader reads the socket. It finds the kind of each message from its first fragments,
 * then streams the message: a notification to the client, a response to the request with its id.
 * It reads the next message only when the current one is consumed, so a slow consumer slows
 * the socket and nothing is buffered.
 */
final private class WsUpstream(
    conn: WSConnection[IO],
    pending: Ref[IO, Option[Map[RequestID, Inbox]]],
    nextId: Ref[IO, Int],
    name: String,
    requestTimeout: FiniteDuration,
    origin: Option[Chunk[Byte]],
    bufferLimit: ResponseBufferLimit
):
  private val printer = Printer.noSpaces

  def call(written: Option[Deferred[IO, Unit]])(wire: WireRequest): ResponseStream =
    // The node gets an id of this socket, never reused: a late response, after a timeout, cannot
    // reach a later request, and two requests of the client can have the same id.
    val newInbox = (Deferred[IO, Either[JrpcError, Unit]], Channel.synchronous[IO, Chunk[Byte]])
      .mapN(Inbox(wire.id, _, _, written))
    val exchange = for
      inbox      <- Resource.eval(newInbox)
      upstreamId <- Resource.eval(nextId.getAndUpdate(_ + 1).map(RequestID.Num(_)))
      register = pending.modify {
        case None       => (None, Some(WsRemote.closedError))
        case Some(byId) => (Some(byId + (upstreamId -> inbox)), None)
      }
      // A closed channel makes the reader drop the rest of the message instead of waiting.
      release = pending.update(_.map(_ - upstreamId)) *> inbox.channel.close.void
      rejected <- Resource.make(register)(_ => release)
      started =
        (conn.send(WSFrame.Text(printer.print(wire.copy(id = upstreamId).asJson))) *> inbox.started.get)
          .timeoutTo(requestTimeout, IO.pure(Left(JrpcErrors.internalError("Lobster WS upstream timeout"))))
          .handleErrorWith(e => warn(s"[$name] WS send failed: ${e.getMessage}").as(Left(WsRemote.unavailableError(e))))
      result <- Resource.eval(rejected.fold(started)(error => IO.pure(Left(error))))
    yield result.as(inbox)

    exchange.respond {
      case Left(error)  => ResponseStream.errors(List(wire.id), error, ErrorSource.Transport(error.message))
      case Right(inbox) =>
        ResponseStream.decode(inbox.channel.stream.flatMap(Stream.chunk), Version.V2, origin, bufferLimit)
    }

  private def nextFragment: IO[Option[Fragment]] =
    conn.receive.flatMap {
      case Some(WSFrame.Text(part, last))   => IO.pure(Some(Fragment(part.getBytes(UTF_8), last, text = true)))
      case Some(WSFrame.Binary(part, last)) => IO.pure(Some(Fragment(part.toArray, last, text = false)))
      case Some(_: WSFrame.Close) | None    => IO.pure(None)
      case Some(_)                          => nextFragment // ping and pong, answered by the JDK
    }

  // The next fragment of the current message. A node that stops in the middle of a message would
  // hold the reader, the request and the client output: it is cut after `requestTimeout`.
  private def continuation: IO[Fragment] =
    nextFragment
      .timeoutTo(requestTimeout, IO.raiseError(UpstreamCut(s"no fragment for $requestTimeout in a message")))
      .flatMap {
        case Some(fragment) => IO.pure(fragment)
        case None           => IO.raiseError(UpstreamCut("upstream connection closed in the middle of a message"))
      }

  private def rest(after: Fragment): Stream[IO, Fragment] =
    if after.last then Stream.empty
    else Stream.eval(continuation).flatMap(fragment => Stream.emit(fragment) ++ rest(fragment))

  // Only the unclassified prefix is bounded. The fragment that reveals the ID can also contain a large result.
  private def classify(first: Fragment): IO[(WsInbound, List[Fragment])] =
    val scan = WsInbound.session()
    def go(
        state: CutResult.Continue,
        seen: List[Fragment],
        current: Fragment,
        remaining: Int
    ): IO[(WsInbound, List[Fragment])] =
      val length = current.bytes.length.min(remaining)
      WsInbound.feed(scan, state, current.bytes, length) match
        case Right(found)                   => IO.pure((found, (current :: seen).reverse))
        case Left(_) if length == remaining =>
          val reason = s"unclassified prefix exceeded maxResponseBufferBytes=${bufferLimit.bytes}"
          IO.pure((WsInbound.Invalid(reason), List(current)))
        case Left(_) if current.last =>
          IO.pure((WsInbound.Invalid("message is not a complete JSON object"), List(current)))
        case Left(next) =>
          val prefix = if length == 0 && seen.nonEmpty then seen else current :: seen
          continuation.flatMap(fragment => go(next, prefix, fragment, remaining - length))
    go(scan.initialState, Nil, first, bufferLimit.bytes.toInt)

  /**
   * Reads the connection until the node closes it. Notifications go to the client.
   *
   * It uses the low-level connection: the high-level one joins the fragments of a message before
   * it gives it, which holds the whole message. The high-level one also sends back each close
   * frame, which fails for the codes that the JDK client does not send (1002, 1003, 1007, 1009,
   * 1010, 1012, 1013, 1014). Here the release of the connection answers a close frame with 1000.
   */
  def read(client: WsUpstream.Client): IO[Unit] =
    nextFragment.flatMap {
      case None        => IO.unit
      case Some(first) => message(first, client) *> read(client)
    }

  private def message(first: Fragment, client: WsUpstream.Client): IO[Unit] =
    classify(first).flatMap { (kind, seen) =>
      kind match
        case WsInbound.Notification =>
          val fragments = Stream.emits(seen) ++ rest(seen.last)
          // A cut message cannot be completed: close the client before another message starts.
          client.notification(
            fragments.zipWithIndex
              .map((fragment, i) => fragment.frame(first = i == 0))
              .handleErrorWith {
                case e: UpstreamCut => Stream.exec(client.closed) ++ Stream.raiseError[IO](e)
                case e              => Stream.raiseError[IO](e)
              }
          )
        case WsInbound.Response(id)    => deliver(id, seen, rest(seen.last), client)
        case WsInbound.Invalid(reason) =>
          warn(s"[$name] WS message dropped ($reason): ${new String(first.bytes.take(256), UTF_8)}") *>
            rest(seen.last).compile.drain
    }

  // The node answers with the id that Lobster sent; the client gets its own id back.
  private def withClientId(seen: List[Fragment], id: IDContext.Found, clientId: RequestID): Stream[IO, Chunk[Byte]] =
    val bytes = Stream.emits(seen).flatMap(fragment => Stream.chunk(fragment.chunk))
    val start =
      seen.iterator.flatMap(_.bytes.iterator).takeWhile(b => b == ' ' || b == '\n' || b == '\r' || b == '\t').length
    val token = s""""id":${clientId.asJson.noSpaces}""".getBytes(UTF_8)
    (bytes.take(start.toLong + id.from) ++ Stream.chunk(Chunk.array(token)) ++ bytes.drop(start.toLong + id.to)).chunks

  private def deliver(
      id: IDContext.Found,
      seen: List[Fragment],
      rest: Stream[IO, Fragment],
      client: WsUpstream.Client
  ): IO[Unit] =
    pending.get.map(_.flatMap(_.get(id.value))).flatMap {
      case None =>
        debug(s"[$name] WS response for unknown id ${id.value.show} dropped") *> rest.compile.drain
      case Some(inbox) =>
        // Once the request stops, `send` fails fast and the rest of the message is dropped.
        // Then wait until the response is written: a subscription ack before its first notification.
        inbox.started.complete(Right(())) *>
          (withClientId(seen, id, inbox.clientId) ++ rest.map(_.chunk))
            .evalMap(chunk => inbox.channel.send(chunk).void)
            .compile
            .drain
            .onError { case _: UpstreamCut => client.closed }
            .guarantee(inbox.channel.close.void) *>
          inbox.written.traverse_(_.get.timeoutTo(requestTimeout, IO.unit))
    }

  /**
   * Answers the requests that wait for a response with an error, and rejects the next ones.
   */
  def fail: IO[Unit] =
    pending.getAndSet(None).flatMap {
      case Some(byId) => byId.values.toList.traverse_(_.started.complete(Left(WsRemote.closedError)))
      case None       => IO.unit
    }

private object WsUpstream:

  /**
   * What the reader needs from the client: where notifications go, and what to do when the
   * node closes the socket.
   */
  final case class Client(notification: Stream[IO, WebSocketFrame] => IO[Unit], closed: IO[Unit])

  // An HTTP request has no client connection: notifications are dropped.
  val none: Client = Client(_.compile.drain, IO.unit)

/**
 * Leaf remote for a WebSocket node.
 *
 * A WebSocket client gets one upstream connection per [[WsRemote]], opened on its first request
 * and closed with the client connection. Subscriptions and their notifications use this
 * connection, so the upstream subscription ids stay valid for the client. If the upstream
 * connection drops, the client is closed with 1012 and must subscribe again.
 *
 * An HTTP client gets a short-lived connection per request. Subscriptions are rejected.
 */
final class WsRemote(
    client: WSClient[IO],
    request: WSRequest,
    check: Check,
    name: String,
    requestTimeout: FiniteDuration,
    exposeMetadata: Boolean = false,
    bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default
) extends Remote:

  private val key = WsSession.Key[WsUpstream]()

  private val origin: Option[Chunk[Byte]] =
    Option.when(exposeMetadata)(
      Chunk.array(s""", "__metadata": {"__lobster_origin": "$name"}""".getBytes(UTF_8))
    )

  override def healthCheck: Check = check

  override def apply(req: RPCRequest): ResponseStream =
    req.transport match
      case Transport.Ws(session, written) =>
        val downstream = WsUpstream.Client(
          session.sendNotification,
          session.output.close(WsCloseCode.ServiceRestart, "upstream connection closed")
        )
        session.resource(key, connect(downstream)).attempt.respond(calls(req.body.materialized.toList, Some(written)))

      case Transport.Http =>
        val (subscriptions, plain) =
          req.body.materialized.toList.partition(_.method.value.toLowerCase.endsWith("subscribe"))
        val rejected = ResponseStream.concat(subscriptions.map { wire =>
          ResponseStream.errors(
            List(wire.id),
            JrpcErrors.invalidRequest(s"${wire.method.value} requires a WebSocket connection")
          )
        })
        val answered =
          if plain.isEmpty then ResponseStream.empty
          else connect(WsUpstream.none).attempt.respond(calls(plain, None))
        rejected ++ answered

  private def calls(wires: List[WireRequest], written: Option[Deferred[IO, Unit]])(
      upstream: Either[Throwable, WsUpstream]
  ): ResponseStream =
    upstream match
      // An HTTP batch: the calls run at the same time, but each response object stays whole.
      case Right(up) => ResponseStream.merge(wires.map(up.call(written)))
      case Left(e)   =>
        val source = ErrorSource.Transport(Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
        warn(s"[$name] WS upstream connection failed: ${e.getMessage}").thenRespond {
          ResponseStream.errors(wires.map(_.id), WsRemote.unavailableError(e), source)
        }

  private def connect(downstream: WsUpstream.Client): Resource[IO, WsUpstream] =
    for
      conn <- Resource
        .makeFull[IO, (WSConnection[IO], IO[Unit])](poll =>
          poll(client.connect(request).allocated.timeout(requestTimeout)) // scalafix:ok DisableSyntax.NoRawAllocated
        )(_._2)
        .map(_._1)
      pending <- IO.ref(Option(Map.empty[RequestID, Inbox])).toResource
      nextId  <- IO.ref(0).toResource
      upstream = WsUpstream(conn, pending, nextId, name, requestTimeout, origin, bufferLimit)
      _ <- upstream
        .read(downstream)
        .guaranteeCase {
          case Outcome.Canceled() => upstream.fail
          case Outcome.Errored(e) =>
            warn(s"[$name] WS upstream failed: ${e.getMessage}") *> upstream.fail *> downstream.closed
          case Outcome.Succeeded(_) =>
            info(s"[$name] WS upstream closed the connection") *> upstream.fail *> downstream.closed
        }
        .background
    yield upstream

object WsRemote:
  val defaultTimeout: FiniteDuration = 45.seconds

  val closedError: JrpcError = JrpcErrors.internalError("Lobster WS upstream connection closed")

  def unavailableError(e: Throwable): JrpcError =
    JrpcErrors.internalError(
      s"Lobster WS upstream unavailable: ${Option(e.getMessage).getOrElse(e.getClass.getSimpleName)}"
    )
