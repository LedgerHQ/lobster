// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import fs2.Chunk
import io.circe.Json
import io.circe.JsonObject
import io.circe.Printer
import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.duration.*

final class Store(val strategy: StoreStrategy) extends Remote:
  import Store.*

  override def healthCheck: Check = strategy.healthCheck

  def apply(req: RPCRequest): ResponseStream =
    val (writes, reads) = req.body.toList.partition(_.method.value == "store.put")
    val calls           = reads.map(call => call.id -> Key.from(call, req.metadata))
    val lookup          = if calls.isEmpty then ResponseStream.empty
    else
      strategy.getAll(calls.map(_._2).distinct).attempt.respond {
        case Left(_)      => failure(calls.map(_._1))
        case Right(found) =>
          ResponseStream.concat(calls.map { (id, key) =>
            found.get(key).filter(_.valid).fold(miss(id))(_.replay(id))
          })
      }
    lookup ++ ResponseStream.concat(writes.map(call => ResponseStream.defer(put(call, req))))

  private def put(call: WireRequest, req: RPCRequest): ResponseStream =
    val write = for
      fields <- call.params.flatMap(_.asObject)
      method <- fields("method").flatMap(_.asString) if method.nonEmpty && method != "store.put"
      millis <- fields("ttlMs").flatMap(_.asNumber).flatMap(_.toLong)
      if millis > 0 && millis <= Long.MaxValue / 1000000L
      entry <- req.body match
        case WireBody.Attached(_, response) =>
          Some(Entry(response.bytes, (response.id.from, response.id.to), response.metadata))
        case _ => Entry.fromJson(fields)
    yield
      val key = Key.from(method, fields("params"), req.metadata)
      strategy.put(key, StoredResponse(entry, millis.millis.fromNow))
    write match
      case None      => ResponseStream.errors(List(call.id), JrpcErrors.invalidParams("Invalid store.put parameters"))
      case Some(run) =>
        run.attempt.respond {
          case Left(_)  => failure(List(call.id))
          case Right(_) => accepted.replay(call.id)
        }

object Store:
  export RPCRequest.Key

  private val metadataPrinter = Printer.noSpaces.copy(colonRight = " ")
  private val accepted        = Entry.result(Json.True, None)

  private def failure(ids: List[RequestID]): ResponseStream =
    val error = JrpcErrors.internalError("Store unavailable")
    ResponseStream.errors(ids, error, ErrorSource.Transport(error.message))

  private[remotes] final class Unavailable(message: String)
      extends IllegalStateException(message)
      with scala.util.control.NoStackTrace

  private def miss(id: RequestID): ResponseStream =
    ResponseStream.errors(List(id), JrpcErrors.internalError("No stored response"), ErrorSource.EmptyResult)

  final case class Entry(bytes: Array[Byte], bounds: (Int, Int), metadata: Option[Chunk[Byte]] = None):
    def valid: Boolean                        = IDContext.validBounds(bounds._1, bounds._2, bytes.length)
    def replay(id: RequestID): ResponseStream = ResponseStream.withId(id, bytes, bounds, metadata)

  object Entry:
    private[Store] def fromJson(fields: JsonObject): Option[Entry] =
      for
        value <- fields("result") if !value.isNull
        if fields("metadata").forall(_.isObject)
      yield
        val metadata = fields("metadata").map { meta =>
          Chunk.array(s""", "__metadata": ${metadataPrinter.print(meta)}""".getBytes(UTF_8))
        }
        result(value, metadata)

    private val prefix                                            = """{"jsonrpc":"2.0","""
    private val placeholder                                       = """"id":0"""
    def result(value: Json, metadata: Option[Chunk[Byte]]): Entry =
      val bytes = s"""$prefix$placeholder,"result":${value.noSpaces}}""".getBytes(UTF_8)
      Entry(bytes, (prefix.length, prefix.length + placeholder.length), metadata)
