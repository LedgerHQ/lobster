// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.*
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import io.circe.Printer
import io.circe.syntax.*
import java.nio.charset.StandardCharsets.UTF_8
import lobster.circe.given
import lobster.scanner.NonBlockingJsonScanner
import org.http4s.client.websocket.WSClient
import org.http4s.client.websocket.WSConnection
import org.http4s.client.websocket.WSDataFrame
import org.http4s.client.websocket.WSFrame
import org.http4s.client.websocket.WSRequest
import org.http4s.websocket.WebSocketFrame
import scala.annotation.tailrec
import scala.concurrent.duration.*
import scodec.bits.ByteVector
import scribe.cats.io.*
import tools.jackson.core.JsonToken
import tools.jackson.core.ObjectReadContext

/**
 * A frame received from a WebSocket upstream.
 */
private[lobster] enum WsInbound:
  /**
   * Answer to the request `id`. Offsets index the frame bytes; `idFrom`/`idTo` bound `"id":value`.
   */
  case Response(id: RequestID, success: Boolean, start: Int, end: Int, idFrom: Int, idTo: Int)

  /**
   * Message pushed by the node, for example a subscription notification.
   */
  case Notification

  case Invalid(reason: String)

private[lobster] object WsInbound:

  private def isBlank(b: Byte): Boolean = b == ' ' || b == '\n' || b == '\r' || b == '\t'

  /**
   * Classifies a frame from the top-level members only. It stops at the first `method` member
   * (a notification) or as soon as it knows the `id` and the outcome of a response.
   */
  def classify(bytes: Array[Byte]): WsInbound =
    @tailrec def trimmed(i: Int): Int = if i > 0 && isBlank(bytes(i - 1)) then trimmed(i - 1) else i
    val end                           = trimmed(bytes.length)
    val parser = NonBlockingJsonScanner.jsonFactory.createParser(ObjectReadContext.empty(), bytes, 0, end)
    try
      if end == 0 || bytes(end - 1) != '}' || parser.nextToken() != JsonToken.START_OBJECT then
        Invalid("frame is not a JSON object")
      else
        val start = parser.currentTokenLocation().getByteOffset.toInt

        @tailrec
        def members(id: Option[(RequestID, Int, Int)], success: Option[Boolean]): WsInbound =
          (id, success) match
            case (Some((rid, from, to)), Some(ok)) => Response(rid, ok, start, end, from, to)
            case _                                 =>
              if parser.nextToken() != JsonToken.PROPERTY_NAME then
                Invalid(if id.isDefined then "response has no result and no error" else "frame has no id")
              else
                val name  = parser.currentName()
                val from  = parser.currentTokenLocation().getByteOffset.toInt
                val value = parser.nextToken()
                name match
                  case "method" => Notification
                  case "id"     =>
                    val rid = value match
                      case JsonToken.VALUE_NUMBER_INT => Some(RequestID.Num(parser.getIntValue))
                      case JsonToken.VALUE_STRING     => Some(RequestID.Txt(parser.getString))
                      case _                          => None
                    val to = parser.currentLocation().getByteOffset.toInt
                    members(rid.map((_, from, to)), success)
                  case "result" =>
                    parser.skipChildren()
                    members(id, success.orElse(Some(value != JsonToken.VALUE_NULL)))
                  case "error" =>
                    parser.skipChildren()
                    members(id, if value == JsonToken.VALUE_NULL then success else Some(false))
                  case _ =>
                    parser.skipChildren()
                    members(id, success)

        members(None, None)
    catch case e: Exception => Invalid(s"malformed JSON: ${e.getMessage}")
    finally parser.close()

  /**
   * The response frames of a classified response, in the shape [[streams.decode]] produces.
   */
  def frames(bytes: Array[Byte], r: Response, origin: Option[Chunk[Byte]]): List[ResponseFrame] =
    val obj = Chunk.array(bytes, r.start, r.end - r.start)
    if r.success then
      val ctx = IDContext(r.id, r.idFrom - r.start, r.idTo - r.start)
      List(ResponseFrame.Header(obj.dropRight(1)), ResponseFrame.BodyEnd(obj.takeRight(1), Some(ctx), origin))
    else List(ResponseFrame.Error(r.id, obj))

/**
 * Fragments of one message. A JDK text message can come in several parts.
 */
final private case class Message(text: List[String], binary: ByteVector):
  def add(frame: WSDataFrame): (Message, Option[Array[Byte]]) =
    val (next, last) = frame match
      case WSFrame.Text(part, last)   => (copy(text = part :: text), last)
      case WSFrame.Binary(part, last) => (copy(binary = binary ++ part), last)
    if !last then (next, None)
    else if next.text.nonEmpty then (Message.empty, Some(next.text.reverse.mkString.getBytes(UTF_8)))
    else (Message.empty, Some(next.binary.toArray))

private object Message:
  val empty: Message = Message(Nil, ByteVector.empty)

/**
 * One WebSocket connection to the node. Requests wait for the response with their `id`.
 */
final private class WsUpstream(
    conn: WSConnection[IO],
    pending: Ref[IO, Option[Map[RequestID, Deferred[IO, List[ResponseFrame]]]]],
    name: String,
    requestTimeout: FiniteDuration,
    origin: Option[Chunk[Byte]]
):
  private val printer = Printer.noSpaces

  def call(wire: WireRequest): IO[List[ResponseFrame]] =
    def failed(error: JrpcError) = List(ResponseFrame.lobsterErrorResponse(wire.id, error))

    Deferred[IO, List[ResponseFrame]].flatMap { answer =>
      pending
        .modify {
          case None                                 => (None, Some(WsRemote.closedError))
          case Some(byId) if byId.contains(wire.id) =>
            (Some(byId), Some(JrpcErrors.invalidRequest(s"request id ${wire.id.show} is already in flight")))
          case Some(byId) => (Some(byId + (wire.id -> answer)), None)
        }
        .flatMap {
          case Some(error) => IO.pure(failed(error))
          case None        =>
            (conn.send(WSFrame.Text(printer.print(wire.asJson))) *> answer.get)
              .timeoutTo(requestTimeout, IO.pure(failed(JrpcErrors.internalError("Lobster WS upstream timeout"))))
              .handleErrorWith(e =>
                warn(s"[$name] WS send failed: ${e.getMessage}").as(failed(WsRemote.unavailableError(e)))
              )
              .guarantee(pending.update(_.map(_ - wire.id)))
        }
    }

  /**
   * Reads the connection until the node closes it. Notifications go to `onNotification`.
   * The close frame is not sent back here: the JDK client only sends codes 1000 and 3000-4999,
   * and the connection release sends 1000.
   */
  def read(onNotification: Array[Byte] => IO[Unit]): IO[Unit] =
    conn.receiveStream
      .takeWhile(!_.isInstanceOf[WSFrame.Close])
      .collect { case data: WSDataFrame => data }
      .mapAccumulate(Message.empty)((acc, frame) => acc.add(frame))
      .collect { case (_, Some(bytes)) => bytes }
      .evalMap(dispatch(_, onNotification))
      .compile
      .drain

  private def dispatch(bytes: Array[Byte], onNotification: Array[Byte] => IO[Unit]): IO[Unit] =
    WsInbound.classify(bytes) match
      case WsInbound.Notification => onNotification(bytes)
      case r: WsInbound.Response  =>
        pending.get.flatMap {
          case Some(byId) if byId.contains(r.id) => byId(r.id).complete(WsInbound.frames(bytes, r, origin)).void
          case _                                 => debug(s"[$name] WS response for unknown id ${r.id.show} dropped")
        }
      case WsInbound.Invalid(reason) =>
        warn(s"[$name] WS frame dropped ($reason): ${new String(bytes.take(256), UTF_8)}")

  /**
   * Answers the requests in flight with an error, and rejects the next ones.
   */
  def fail: IO[Unit] =
    pending.getAndSet(None).flatMap {
      case Some(byId) =>
        byId.toList.traverse_((id, answer) =>
          answer.complete(List(ResponseFrame.lobsterErrorResponse(id, WsRemote.closedError)))
        )
      case None => IO.unit
    }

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
    exposeMetadata: Boolean = false
) extends Remote:

  private val key = WsSession.Key[WsUpstream]()

  private val origin: Option[Chunk[Byte]] =
    Option.when(exposeMetadata)(
      Chunk.array(s""", "__metadata": {"__lobster_origin": "$name"}""".getBytes(UTF_8))
    )

  override def healthCheck: Check = check

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    req.transport match
      case Transport.Ws(session) =>
        val open = connect(
          bytes => session.send(WebSocketFrame.Text(ByteVector.view(bytes))),
          session.close(WsCloseCode.ServiceRestart, "upstream connection closed")
        )
        Stream.eval(session.resource(key, open).attempt).flatMap(calls(req.body.toList))

      case Transport.Http =>
        val (subscriptions, plain) = req.body.toList.partition(_.method.value.toLowerCase.endsWith("subscribe"))
        val rejected               = Stream.emits(subscriptions).map { wire =>
          ResponseFrame.lobsterErrorResponse(
            wire.id,
            JrpcErrors.invalidRequest(s"${wire.method.value} requires a WebSocket connection")
          )
        }
        val answered =
          if plain.isEmpty then Stream.empty
          else Stream.resource(connect(_ => IO.unit, IO.unit).attempt).flatMap(calls(plain))
        rejected ++ answered

  private def calls(wires: List[WireRequest])(upstream: Either[Throwable, WsUpstream]): Stream[IO, ResponseFrame] =
    upstream match
      case Right(up) => Stream.emits(wires).parEvalMapUnordered(wires.size)(up.call).flatMap(Stream.emits)
      case Left(e)   =>
        Stream.exec(warn(s"[$name] WS upstream connection failed: ${e.getMessage}")) ++
          Stream.emits(wires).map(wire => ResponseFrame.lobsterErrorResponse(wire.id, WsRemote.unavailableError(e)))

  private def connect(onNotification: Array[Byte] => IO[Unit], onClosed: IO[Unit]): Resource[IO, WsUpstream] =
    for
      conn <- Resource
        .makeFull[IO, (WSConnection[IO], IO[Unit])](poll =>
          poll(client.connect(request).allocated.timeout(requestTimeout))
        )(_._2)
        .map(_._1)
      pending <- IO.ref(Option(Map.empty[RequestID, Deferred[IO, List[ResponseFrame]]])).toResource
      upstream = WsUpstream(conn, pending, name, requestTimeout, origin)
      _ <- upstream
        .read(onNotification)
        .guaranteeCase {
          case Outcome.Canceled()   => upstream.fail
          case Outcome.Errored(e)   => warn(s"[$name] WS upstream failed: ${e.getMessage}") *> upstream.fail *> onClosed
          case Outcome.Succeeded(_) => info(s"[$name] WS upstream closed the connection") *> upstream.fail *> onClosed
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
