// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import io.circe.syntax.*
import lobster.circe.given
import org.http4s.Headers
import org.http4s.Method
import org.http4s.Uri
import org.http4s.client.websocket.WSClient
import org.http4s.client.websocket.WSFrame
import org.http4s.client.websocket.WSRequest
import scala.concurrent.duration.*
import scribe.cats.io.*

final case class WsReconnectPolicy(
    maxRetries: Int = 5,
    baseBackoff: FiniteDuration = 200.millis,
    maxBackoff: FiniteDuration = 5.seconds
)

class WsRemote(
    wsClient: WSClient[IO],
    uri: Uri,
    headers: Headers,
    check: Check,
    name: String,
    exposeMetadata: Boolean = false
) extends Remote:

  private val policy = WsReconnectPolicy()

  private val originMetaBytes: Option[Chunk[Byte]] =
    Option.when(exposeMetadata)(
      Chunk.array(s""", "__metadata": {"__lobster_origin": "$name"}""".getBytes("UTF-8"))
    )

  override def healthCheck: Check = check

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    req.body.shape match
      case Shape.Single   => streamWithReconnect(req.body.values.head, req.caller, policy.maxRetries)
      case Shape.Multiple =>
        Stream.emits(
          req.body.values.toList.map(wire =>
            ResponseFrame.lobsterErrorResponse(wire.id, JrpcErrors.invalidRequest("batches not supported on WebSocket"))
          )
        )

  private def parseFrame(text: String): ResponseFrame =
    val bytes = Chunk.array(text.getBytes("UTF-8"))
    io.circe.parser.parse(text) match
      case Right(json) if json.hcursor.downField("error").succeeded =>
        val id = json.hcursor.get[RequestID]("id").toOption.getOrElse(RequestID.Num(0))
        ResponseFrame.Error(id, bytes)
      case Right(json) =>
        val id = json.hcursor.get[RequestID]("id").toOption
        ResponseFrame.BodyEnd(bytes, id.map(IDContext(_, 0, bytes.size)), originMetaBytes)
      case Left(_) =>
        ResponseFrame.BodyEnd(bytes, None, originMetaBytes)

  // Opens one upstream WS connection, sends the request, and streams all incoming frames.
  // Raises UpstreamClosed when the server closes — the caller decides whether to reconnect.
  private def openUpstream(wire: WireRequest, caller: Caller): Stream[IO, ResponseFrame] =
    val request = WSRequest(uri, headers ++ caller.correlationHeaders, Method.GET)
    Stream.resource(wsClient.connectHighLevel(request)).flatMap { conn =>
      val sent   = Stream.exec(conn.send(WSFrame.Text(wire.asJson.noSpaces)))
      val frames = conn.receiveStream.collect { case WSFrame.Text(data, _) => data }.map(parseFrame)
      sent ++ frames ++ Stream.raiseError[IO](RuntimeException("upstream WS connection closed"))
    }

  private def streamWithReconnect(wire: WireRequest, caller: Caller, retriesLeft: Int): Stream[IO, ResponseFrame] =
    openUpstream(wire, caller).handleErrorWith { err =>
      if retriesLeft > 0 then
        val attempt = policy.maxRetries - retriesLeft + 1
        val backoff = (policy.baseBackoff * attempt.toLong).min(policy.maxBackoff)
        Stream.exec(
          warn(s"[$name] WS upstream dropped (${err.getMessage}); reconnecting in $backoff (retriesLeft=$retriesLeft)")
        ) ++ Stream.sleep_[IO](backoff) ++ streamWithReconnect(wire, caller, retriesLeft - 1)
      else
        Stream.exec(error(s"[$name] WS reconnect budget exhausted", err)) ++
          Stream.emit(
            ResponseFrame.lobsterErrorResponse(
              wire.id,
              JrpcErrors.internalError(s"Lobster WS upstream unavailable: ${err.getMessage}")
            )
          )
    }
