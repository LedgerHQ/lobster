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
    val cache                  = req.store.fold("")(_.cacheName)
    def key(call: WireRequest) = Key(cache, call.method.value, call.params, req.metadata)
    req.store.flatMap(_.keep) match
      case Some(value) => strategy.put(key(req.body.values.head), value).thenRespond(ResponseStream.empty)
      case None        =>
        val calls = req.body.toList.map(call => call -> key(call))
        strategy.getAll(calls.map(_._2).distinct).respond { found =>
          ResponseStream.concat(calls.map { (call, k) =>
            found.get(k) match
              case Some(entry) if IDContext.validBounds(entry.bounds._1, entry.bounds._2, entry.bytes.length) =>
                ResponseStream.withId(call.id, entry.bytes, entry.bounds, entry.metadata)
              case _ => miss(call.id)
          })
        }

object Store:
  private[lobster] def miss(id: RequestID): ResponseStream =
    ResponseStream.errors(List(id), JrpcErrors.internalError("No stored response"), ErrorSource.EmptyResult)

  final case class Key(
      cacheName: String,
      method: String,
      params: Option[Json],
      metadata: Map[String, String] = Map.empty
  )
  final case class Entry(bytes: Array[Byte], bounds: (Int, Int), metadata: Option[Chunk[Byte]] = None)
