// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Supervisor
import cats.syntax.traverse.*
import fs2.Chunk
import lobster.cache.ResponseCache.Entry
import lobster.cache.ResponseCache.Key
import lobster.remotes.Cached
import scala.concurrent.duration.FiniteDuration

/**
 * Keeps responses in a remote: reads and writes are requests (see [[StoreCall]]), so any remote can stand in front
 * of the one that has the data. Writes run in the background.
 */
final class RemoteStore private (store: Remote, background: Supervisor[IO]) extends ResponseCache:

  val maxBytes: Long = RemoteStore.MaxResponseBytes

  override val remote: Option[Remote] = Some(store)

  def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
    val requests = keys.distinct.groupBy(key => (key.cacheName, key.metadata)).values.toList
    store.healthCheck.get.ifM(
      requests.flatMap(NonEmptyList.fromList).traverse(read).map(_.flatten.toMap),
      IO.pure(Map.empty)
    )

  // The keys of a batch can come from calls with the same id, so the calls to the store have their own ids.
  private def read(keys: NonEmptyList[Key]): IO[List[(Key, Entry)]] =
    val calls = keys.zipWithIndex.map((key, i) => RequestID.Num(i) -> key)
    val keyOf = calls.toList.toMap[RequestID, Key]
    store(request(calls, None))
      .through(Cached.completeResponses(maxBytes))
      .map((bytes, end) =>
        end.id match
          case id: IDContext.Found if id.isValidFor(bytes.length) =>
            keyOf.get(id.value).map(_ -> Entry(bytes, (id.from, id.to), end.metadata))
          case _ => None
      )
      .unNone
      .compile
      .toList

  def put(
      key: Key,
      bytes: Array[Byte],
      bounds: (Int, Int),
      ttl: FiniteDuration,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    IO.delay(StoredResponse(Entry(bytes, bounds, metadata), ttl.fromNow)).flatMap { response =>
      val write = store(request(NonEmptyList.one(RequestID.Num(0) -> key), Some(response)))
      store.healthCheck.get.flatMap(IO.whenA(_)(background.supervise(write.compile.drain.attempt).void))
    }

  def cleanUp: IO[Unit] = IO.unit

  private def request(calls: NonEmptyList[(RequestID, Key)], keep: Option[StoredResponse]): RPCRequest =
    val wires = calls.map((id, key) => WireRequest(id, RpcMethod(key.method), key.params))
    val body  = if wires.tail.isEmpty then RequestBody.single(wires.head) else RequestBody.multiple(wires)
    val key   = calls.head._2
    RPCRequest(WireBody.Built(body), key.metadata, store = Some(StoreCall(key.cacheName, keep)))

object RemoteStore:
  // A larger response is not kept.
  private val MaxResponseBytes = 64L * 1024L * 1024L

  def resource(store: Remote): Resource[IO, RemoteStore] =
    Supervisor[IO](await = false).map(RemoteStore(store, _))
