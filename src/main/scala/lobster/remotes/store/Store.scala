// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import fs2.Chunk
import io.circe.Json

/**
 * The wire protocol is the same for all storage strategies. A successful write has no response.
 */
final class Store(val strategy: StoreStrategy) extends Remote:
  import Store.*

  override def healthCheck: Check = strategy.healthCheck

  def apply(req: RPCRequest): ResponseStream =
    req.store match
      case Some(StoreCall.Write(value)) =>
        strategy.put(Key.from(req.body.values.head, req.metadata), value).thenRespond(ResponseStream.empty)
      case Some(StoreCall.Read) | None =>
        val calls = req.body.toList.map(call => call -> Key.from(call, req.metadata))
        strategy.getAll(calls.map(_._2).distinct).respond { found =>
          ResponseStream.concat(calls.map { (call, k) =>
            found.get(k) match
              case Some(entry) if entry.valid =>
                ResponseStream.withId(call.id, entry.bytes, entry.bounds, entry.metadata)
              case _ => miss(call.id)
          })
        }

object Store:
  private[remotes] final class Unavailable(message: String) extends IllegalStateException(message)

  private[lobster] def miss(id: RequestID): ResponseStream =
    ResponseStream.errors(List(id), JrpcErrors.internalError("No stored response"), ErrorSource.EmptyResult)

  final case class Key(
      method: String,
      params: Option[Json],
      metadata: Map[String, String] = Map.empty
  )

  object Key:
    def from(call: WireRequest, metadata: Map[String, String]): Key = Key(call.method.value, call.params, metadata)

  final case class Entry(bytes: Array[Byte], bounds: (Int, Int), metadata: Option[Chunk[Byte]] = None):
    def valid: Boolean = IDContext.validBounds(bounds._1, bounds._2, bytes.length)
