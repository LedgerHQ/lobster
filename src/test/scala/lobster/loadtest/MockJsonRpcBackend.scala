// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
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

final case class BackendState(healthy: Boolean, rpcError: Boolean)

final class MockJsonRpcBackend private (
    val port: Int,
    val name: String,
    private[loadtest] val state: Ref[IO, BackendState]
):
  def setHealthy(value: Boolean): IO[Unit] =
    state.update(_.copy(healthy = value))

  def setRpcError(value: Boolean): IO[Unit] =
    state.update(_.copy(rpcError = value))

  def reset: IO[Unit] =
    state.set(BackendState(healthy = true, rpcError = false))

  private def handleMethod(method: String, id: Json): IO[Json] =
    state.get.map: s =>
      if s.rpcError then
        Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "error"   -> Json.obj("code" -> (-32000).asJson, "message" -> "backend error (simulated)".asJson),
          "id"      -> id
        )
      else
        val result = method match
          case "eth_blockNumber"      => Json.fromString("0x134e82a")
          case "eth_chainId"          => Json.fromString("0x1")
          case "net_version"          => Json.fromString("1")
          case "web3_clientVersion"   => Json.fromString(s"mock-backend/$name")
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
        Json.obj("jsonrpc" -> "2.0".asJson, "result" -> result, "id" -> id)

object MockJsonRpcBackend:

  // ~1 MB pre-computed eth_getLogs response — built once, served as raw bytes (no per-request serialization)
  private val largeLogsResponseStr: String =
    val hexData = "ab" * 2500
    val entry   =
      s"""{"address":"0x${"a1" * 20}","topics":["0x${"b2" * 32}"],"data":"0x$hexData","blockNumber":"0x134e82a","transactionHash":"0x${"c3" * 32}","logIndex":"0x0","blockHash":"0x${"d4" * 32}","transactionIndex":"0x0","removed":false}"""
    s"""{"jsonrpc":"2.0","result":[${Seq.fill(200)(entry).mkString(",")}],"id":1}"""

  private val largeLogsResponse: fs2.Chunk[Byte] =
    fs2.Chunk.array(largeLogsResponseStr.getBytes(StandardCharsets.UTF_8))

  private val largeLogsResponseJson: Json =
    parseJson(largeLogsResponseStr).getOrElse(Json.Null)

  private def routes(backend: MockJsonRpcBackend): HttpRoutes[IO] =
    val state = backend.state

    HttpRoutes.of[IO] {
      case GET -> Root / "health" =>
        state.get.flatMap: s =>
          val body =
            Json.obj("status" -> (if s.healthy then "healthy" else "unhealthy").asJson, "server" -> backend.name.asJson)
          if s.healthy then Ok(body)
          else ServiceUnavailable(body)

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
        req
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
                      if method == "eth_getLogs" && !s.rpcError then IO.pure(largeLogsResponseJson)
                      else backend.handleMethod(method, id)
                    responses.flatMap(rs => Ok(Json.arr(rs*)))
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
                    if method == "eth_getLogs" && !s.rpcError then
                      IO.pure(
                        Response[IO](Status.Ok)
                          .withBodyStream(fs2.Stream.chunk(largeLogsResponse))
                          .withContentType(`Content-Type`(MediaType.application.json))
                      )
                    else backend.handleMethod(method, id).flatMap(Ok(_))
                case Left(_) =>
                  Ok(
                    Json.obj(
                      "jsonrpc" -> "2.0".asJson,
                      "error"   -> Json.obj("code" -> (-32700).asJson, "message" -> "parse error".asJson),
                      "id"      -> Json.Null
                    )
                  )
    }

  def start(serverName: String, serverPort: Int): Resource[IO, MockJsonRpcBackend] =
    for
      state <- Resource.eval(Ref.of[IO, BackendState](BackendState(healthy = true, rpcError = false)))
      backend = new MockJsonRpcBackend(serverPort, serverName, state)
      _ <- EmberServerBuilder
        .default[IO]
        .withHost(host"0.0.0.0")
        .withPort(Port.fromInt(serverPort).get)
        .withHttpApp(Router("/" -> routes(backend)).orNotFound)
        .build
    yield backend
