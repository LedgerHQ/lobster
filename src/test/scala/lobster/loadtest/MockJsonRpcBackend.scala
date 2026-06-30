// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import fs2.Chunk
import fs2.Pure
import fs2.Stream
import io.circe.*
import io.circe.parser.parse as parseJson
import io.circe.syntax.*
import java.nio.charset.StandardCharsets
import org.http4s.*
import org.http4s.circe.CirceEntityEncoder.*
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.`Content-Type`
import org.http4s.server.Router
import scala.concurrent.duration.*

final case class BackendState(healthy: Boolean, rpcError: Boolean, partialRpcError: Boolean)

final class MockJsonRpcBackend private (
    val name: String,
    private[loadtest] val state: Ref[IO, BackendState],
    private[loadtest] val backendLatency: FiniteDuration
):

  def setHealthy(value: Boolean): IO[Unit]         = state.update(_.copy(healthy = value))
  def setRpcError(value: Boolean): IO[Unit]        = state.update(_.copy(rpcError = value))
  def setPartialRpcError(value: Boolean): IO[Unit] = state.update(_.copy(partialRpcError = value))
  def reset: IO[Unit] = state.set(BackendState(healthy = true, rpcError = false, partialRpcError = false))

object MockJsonRpcBackend:

  // ~5 MB pre-computed eth_getLogs response — built once, shared across requests
  private val hexData = "ab" * 2500
  private val entry   =
    s"""{"address":"0x${"a1" * 20}","topics":["0x${"b2" * 32}"],"data":"0x$hexData","blockNumber":"0x134e82a","transactionHash":"0x${"c3" * 32}","logIndex":"0x0","blockHash":"0x${"d4" * 32}","transactionIndex":"0x0","removed":false}"""
  private val largeLogsResult = s"[${Seq.fill(1000)(entry).mkString(",")}]"

  // Parsed once; used in the batch path to compose a response with the actual
  // request id (rather than a hardcoded value). Sharing the large Json tree
  // avoids re-allocating the result per request.
  private val largeLogsResultJson: Json = parseJson(largeLogsResult).getOrElse(Json.Null)

  private val largeLogsResponseStr: String =
    s"""{"jsonrpc":"2.0","result":$largeLogsResult,"id":1}"""

  // Backing bytes pre-sliced into 8 KB chunks to simulate TCP fragmentation
  private val networkChunkSize = 8 * 1024

  private val largeLogsResponseBytes: Array[Byte] =
    largeLogsResponseStr.getBytes(StandardCharsets.UTF_8)

  private val largeLogsResponseSlices: IndexedSeq[Chunk.ArraySlice[Byte]] =
    (0 until largeLogsResponseBytes.length by networkChunkSize).map(offset =>
      Chunk.ArraySlice(largeLogsResponseBytes, offset, networkChunkSize.min(largeLogsResponseBytes.length - offset))
    )

  private val largeLogsChunkedBodyStream: Stream[Pure, Byte] =
    Stream.emits(largeLogsResponseSlices).flatMap(Stream.chunk)

  private def smallResult(method: String, backendName: String): Json =
    method match
      case "eth_blockNumber"      => Json.fromString("0x134e82a")
      case "eth_chainId"          => Json.fromString("0x1")
      case "net_version"          => Json.fromString("1")
      case "web3_clientVersion"   => Json.fromString(s"mock-backend/$backendName")
      case "eth_getBlockByNumber" =>
        Json.obj(
          "number"     -> "0x134e82a".asJson,
          "hash"       -> "0x00abc123def456".asJson,
          "parentHash" -> "0x00abc123def455".asJson,
          "gasUsed"    -> "0xf4240".asJson,
          "gasLimit"   -> "0x1c9c380".asJson,
          "timestamp"  -> "0x65a1b2c3".asJson
        )
      case _ => Json.fromString("0x134e82a")

  private def handleMethodJson(method: String, id: Json, s: BackendState, backendName: String): IO[Json] =
    IO.pure:
      if s.rpcError then
        Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "error"   -> Json.obj("code" -> (-32000).asJson, "message" -> "backend error (simulated)".asJson),
          "id"      -> id
        )
      else Json.obj("jsonrpc" -> "2.0".asJson, "result" -> smallResult(method, backendName), "id" -> id)

  private def httpRoutes(backend: MockJsonRpcBackend): HttpRoutes[IO] =
    val state   = backend.state
    val latency = backend.backendLatency
    HttpRoutes.of[IO] {
      case GET -> Root / "health" =>
        state.get.flatMap: s =>
          val body = Json.obj(
            "status" -> (if s.healthy then "healthy" else "unhealthy").asJson,
            "server" -> backend.name.asJson
          )
          if s.healthy then Ok(body) else ServiceUnavailable(body)

      case req @ POST -> Root / "admin" / "healthy" =>
        req
          .as[String]
          .flatMap: body =>
            val v = body.trim == "true" || body.trim == "1"
            state.update(_.copy(healthy = v)) *> Ok("")

      case req @ POST -> Root / "admin" / "rpc-error" =>
        req
          .as[String]
          .flatMap: body =>
            val v = body.trim == "true" || body.trim == "1"
            state.update(_.copy(rpcError = v)) *> Ok("")

      case req @ POST -> Root =>
        IO.sleep(latency) *> req
          .as[String]
          .flatMap: raw =>
            val trimmed = raw.trim
            if trimmed.startsWith("[") then
              parseJson(trimmed) match
                case Right(arr) =>
                  val requests = arr.asArray.getOrElse(Vector.empty)
                  state.get.flatMap: s =>
                    val responses = requests.toList.traverse: r =>
                      val method = r.hcursor.get[String]("method").getOrElse("")
                      val id     = r.hcursor.get[Json]("id").getOrElse(Json.Null)
                      if method == "eth_getLogs" && !s.rpcError && !s.partialRpcError then
                        // Use the actual request id so that Failover's req.byID(lr.id)
                        // lookup resolves the correct WireRequest for potential retries.
                        IO.pure(Json.obj("jsonrpc" -> "2.0".asJson, "result" -> largeLogsResultJson, "id" -> id))
                      else if method == "eth_getLogs" && s.partialRpcError && !s.rpcError then
                        IO.pure(
                          Json.obj(
                            "jsonrpc" -> "2.0".asJson,
                            "error"   -> Json
                              .obj("code" -> (-32000).asJson, "message" -> "backend error (simulated)".asJson),
                            "id" -> id
                          )
                        )
                      else handleMethodJson(method, id, s, backend.name)
                    // Serialize to bytes and stream in 8 KB chunks — same TCP fragmentation
                    // behaviour as the single-request eth_getLogs path.
                    responses.map: rs =>
                      val bytes  = Json.arr(rs*).noSpaces.getBytes(StandardCharsets.UTF_8)
                      val slices = (0 until bytes.length by networkChunkSize).map: offset =>
                        Chunk.ArraySlice(bytes, offset, networkChunkSize.min(bytes.length - offset))
                      Response[IO](Status.Ok)
                        .withBodyStream(Stream.emits(slices).flatMap(Stream.chunk).covary[IO])
                        .withContentType(`Content-Type`(MediaType.application.json))
                case Left(_) =>
                  Ok(
                    Json.arr(
                      Json.obj(
                        "jsonrpc" -> "2.0".asJson,
                        "error"   -> Json.obj("code" -> (-32700).asJson, "message" -> "parse error".asJson),
                        "id"      -> Json.Null
                      )
                    )
                  )
            else
              parseJson(trimmed) match
                case Right(obj) =>
                  val method = obj.hcursor.get[String]("method").getOrElse("")
                  val id     = obj.hcursor.get[Json]("id").getOrElse(Json.Null)
                  state.get.flatMap: s =>
                    if method == "eth_getLogs" && !s.rpcError && !s.partialRpcError then
                      IO.pure(
                        Response[IO](Status.Ok)
                          .withBodyStream(largeLogsChunkedBodyStream.covary[IO])
                          .withContentType(`Content-Type`(MediaType.application.json))
                      )
                    else if method == "eth_getLogs" && s.partialRpcError && !s.rpcError then
                      Ok(
                        Json.obj(
                          "jsonrpc" -> "2.0".asJson,
                          "error"   -> Json
                            .obj("code" -> (-32000).asJson, "message" -> "backend error (simulated)".asJson),
                          "id" -> id
                        )
                      )
                    else handleMethodJson(method, id, s, backend.name).flatMap(Ok(_))
                case Left(_) =>
                  Ok(
                    Json.obj(
                      "jsonrpc" -> "2.0".asJson,
                      "error"   -> Json.obj("code" -> (-32700).asJson, "message" -> "parse error".asJson),
                      "id"      -> Json.Null
                    )
                  )
    }

  def start(
      serverName: String,
      serverPort: Int,
      backendLatency: FiniteDuration = Duration.Zero
  ): Resource[IO, MockJsonRpcBackend] =
    for
      state <- Resource.eval(
        Ref.of[IO, BackendState](BackendState(healthy = true, rpcError = false, partialRpcError = false))
      )
      backend = new MockJsonRpcBackend(serverName, state, backendLatency)
      _ <- EmberServerBuilder
        .default[IO]
        .withHost(host"0.0.0.0")
        .withPort(Port.fromInt(serverPort).get)
        .withHttpApp(Router("/" -> httpRoutes(backend)).orNotFound)
        .build
    yield backend
