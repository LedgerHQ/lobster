// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import io.circe.syntax.*
import lobster.circe.given
import org.http4s.Headers
import org.http4s.Method
import org.http4s.Status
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
    batchCompatible: Boolean,
    policy: WsReconnectPolicy = WsReconnectPolicy()
) extends Remote:

  override def healthCheck: Check = check

  override def apply(req: HttpRequest): IO[RouteResult] =
    val response = req.body.shape match
      case Shape.Single   => subscription(req.body.values.head)
      case Shape.Multiple =>
        if batchCompatible then nativeBatch(req.body)
        else explodeBatch(req.body)
    IO.pure(RouteResult.Found(HttpResponse(Status.Ok, response)))

  private def textFrame(json: io.circe.Json): WSFrame.Text =
    WSFrame.Text(json.noSpaces)

  // Does NOT route on `params.subscription` — only picks the frame variant for encoder/metrics.
  private def frameToResponse(text: String): ResponseFrame =
    val bytes = Chunk.array(text.getBytes("UTF-8"))
    io.circe.parser.parse(text) match
      case Right(json) if json.hcursor.downField("error").succeeded =>
        val id = json.hcursor.get[RequestID]("id").toOption.getOrElse(RequestID.Num(0))
        ResponseFrame.Error(id, bytes)
      case Right(json) =>
        val id = json.hcursor.get[RequestID]("id").toOption
        ResponseFrame.BodyEnd(bytes, id.map(IDContext(_, 0, bytes.size)))
      case Left(_) =>
        ResponseFrame.BodyEnd(bytes, None)

  // Cancelling the stream closes the upstream connection (unsubscribes). Normal upstream close is treated as a retriable drop.
  private def subscription(wire: WireRequest): Stream[IO, ResponseFrame] =
    connected(wire, policy.maxRetries)

  private def oneConnection(wire: WireRequest): Stream[IO, ResponseFrame] =
    Stream.resource(wsClient.connectHighLevel(WSRequest(uri, headers, Method.GET))).flatMap { conn =>
      val sent   = Stream.exec(conn.send(textFrame(wire.asJson)))
      val frames = conn.receiveStream.collect { case WSFrame.Text(data, _) => data }.map(frameToResponse)
      // Completion of receiveStream == upstream closed: raise so reconnect kicks in.
      sent ++ frames ++ Stream.raiseError[IO](WsRemote.UpstreamClosed)
    }

  private def connected(wire: WireRequest, retriesLeft: Int): Stream[IO, ResponseFrame] =
    oneConnection(wire).handleErrorWith { err =>
      if retriesLeft > 0 then
        val attempt = policy.maxRetries - retriesLeft + 1
        val backoff = (policy.baseBackoff * attempt.toLong).min(policy.maxBackoff)
        Stream.exec(
          warn(s"[$name] WS upstream dropped (${err.getMessage}); reconnecting in $backoff (retriesLeft=$retriesLeft)")
        ) ++ Stream.sleep_[IO](backoff) ++ connected(wire, retriesLeft - 1)
      else
        Stream.exec(error(s"[$name] WS reconnect budget exhausted", err)) ++
          Stream.emit(
            ResponseFrame.lobsterErrorResponse(
              wire.id,
              JrpcError(-32603, s"Lobster WS upstream unavailable: ${err.getMessage}", None)
            )
          )
    }

  private def explodeBatch(body: RequestBody): Stream[IO, ResponseFrame] =
    Stream.evalSeq(body.values.toList.parTraverse(singleRoundTrip))

  private def singleRoundTrip(wire: WireRequest): IO[ResponseFrame] =
    wsClient
      .connectHighLevel(WSRequest(uri, headers, Method.GET))
      .use { conn =>
        conn.send(textFrame(wire.asJson)) >>
          conn.receiveStream
            .collect { case WSFrame.Text(data, _) => data }
            .head
            .compile
            .lastOrError
            .map(frameToResponse)
      }
      .timeout(30.seconds)
      .handleError(e => ResponseFrame.lobsterErrorResponse(wire.id, JrpcError(-32603, e.getMessage, None)))

  private def nativeBatch(body: RequestBody): Stream[IO, ResponseFrame] =
    Stream.resource(wsClient.connectHighLevel(WSRequest(uri, headers, Method.GET))).flatMap { conn =>
      Stream.exec(conn.send(textFrame(body.asJson))) ++
        conn.receiveStream.collect { case WSFrame.Text(data, _) => data }.head.map(frameToResponse)
    }

object WsRemote:
  case object UpstreamClosed extends RuntimeException("upstream WS connection closed")
