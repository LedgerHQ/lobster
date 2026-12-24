// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.ResourceIO
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import lobster.cache.CachePolicies
import lobster.cache.ResponseCache
import lobster.desc.ByteSize
import lobster.desc.CacheConnectorDesc
import lobster.desc.CacheDesc
import lobster.desc.CacheDriver
import lobster.desc.CacheEmptyMode
import lobster.desc.CachePolicyDesc
import lobster.desc.MatchPattern
import lobster.desc.MemoryConnectorDesc
import org.http4s.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Router
import org.http4s.server.Server
import scala.concurrent.duration.FiniteDuration

object Fixtures {

  /**
   * One policy that stores every response in `cache` for `ttl`.
   */
  def cacheAll(cache: ResponseCache, ttl: FiniteDuration): CachePolicies =
    CachePolicies(List(CachePolicies.Policy(cache, cacheAllPolicy(ttl))))

  /**
   * A policy that matches no request: `cache` only bounds the size of a response in flight.
   */
  def cacheNothing(cache: ResponseCache): CachePolicies =
    val policy = CachePolicyDesc(connector = "mem", method = MatchPattern.Not(MatchPattern.Any))
    CachePolicies(List(CachePolicies.Policy(cache, policy)))

  /**
   * A configuration that stores every response in memory for `ttl`.
   */
  def cacheAllDesc(maxTotalSize: ByteSize, ttl: FiniteDuration): CacheDesc =
    CacheDesc(
      connectors = List(CacheConnectorDesc(CacheDriver.Memory, Some("mem"), MemoryConnectorDesc(maxTotalSize))),
      policies = List(cacheAllPolicy(ttl))
    )

  private def cacheAllPolicy(ttl: FiniteDuration): CachePolicyDesc =
    CachePolicyDesc(connector = "mem", empty = CacheEmptyMode.Allow, ttl = ttl)

  /**
   * Builds an [[IDContext]] pointing at the depth-1 `"id":value` token within `bytes`.
   * Used by test mocks that hand-craft response frames without going through the real scanner;
   * mirrors the depth/string-aware logic of the production scanner so cached entries store the
   * correct byte range.
   */
  def idContextOf(bytes: Array[Byte], id: RequestID): IDContext.Found =
    val needle = id match
      case RequestID.Num(v) => s""""id":$v""".getBytes("UTF-8")
      case RequestID.Txt(v) => s""""id":"$v"""".getBytes("UTF-8")

    def needleAt(i: Int): Boolean =
      i + needle.length <= bytes.length &&
        java.util.Arrays.equals(bytes, i, i + needle.length, needle, 0, needle.length)

    @scala.annotation.tailrec
    def go(i: Int, depth: Int, inString: Boolean, escaped: Boolean): Int =
      if i >= bytes.length then -1
      else
        val b = bytes(i)
        if escaped then go(i + 1, depth, inString, false)
        else if inString then
          if b == '\\' then go(i + 1, depth, true, true)
          else if b == '"' then go(i + 1, depth, false, false)
          else go(i + 1, depth, true, false)
        else if depth == 1 && needleAt(i) then i
        else
          b.toChar match
            case '{' | '[' => go(i + 1, depth + 1, false, false)
            case '}' | ']' => go(i + 1, depth - 1, false, false)
            case '"'       => go(i + 1, depth, true, false)
            case _         => go(i + 1, depth, false, false)

    val idx = go(0, 0, false, false)
    if idx < 0 then sys.error(s"idContextOf: no top-level id token found in ${new String(bytes, "UTF-8")}")
    IDContext(id, idx, idx + needle.length)

  /**
   * Build a BodyEnd whose IDContext is computed from the given bytes.
   */
  def bodyEnd(bytes: Array[Byte], id: RequestID): ResponseFrame.BodyEnd =
    ResponseFrame.BodyEnd(fs2.Chunk.array(bytes), idContextOf(bytes, id))

  case class RemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)

    override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      val responses = req.body.toList.flatMap { r =>
        val idJson = r.id match
          case RequestID.Num(v) => v.asJson
          case RequestID.Txt(v) => v.asJson
        val json  = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> idJson, "result" -> i.asJson)
        val bytes = json.noSpaces.getBytes("UTF-8")
        List(bodyEnd(bytes, r.id))
      }
      Stream.emits(responses)

    override val healthCheck: Check = Check(healthy)

  def mkJrpcRequest(method: String, id: Int = 1, params: Option[Json] = None): WireRequest =
    WireRequest(RequestID.Num(id), RpcMethod(method), params)

  val someJrpcRequest: WireRequest = WireRequest(id = RequestID.Num(1), method = RpcMethod("method"), params = None)
  val someRequest: RPCRequest      = RPCRequest(
    body = WireBody.Built(RequestBody.single(someJrpcRequest))
  )

  def serve(routes: HttpRoutes[IO], port: Int): ResourceIO[Server] = {
    EmberServerBuilder
      .default[IO]
      .withHost(host"0.0.0.0")
      .withPort(Port.fromInt(port).get)
      .withHttpApp(Router("/" -> routes).orNotFound)
      .build
  }

}
