// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package cache

import cats.effect.IO
import cats.effect.Resource
import com.github.benmanes.caffeine.cache.Cache
import com.github.benmanes.caffeine.cache.Caffeine
import com.github.benmanes.caffeine.cache.Expiry
import com.github.benmanes.caffeine.cache.Ticker
import com.github.benmanes.caffeine.cache.Weigher
import fs2.Chunk
import fs2.Stream
import java.time.Duration
import lobster.cache.ResponseCache.Entry
import lobster.cache.ResponseCache.Key
import lobster.desc.RemoteDesc
import scala.concurrent.duration.FiniteDuration

/**
 * Keeps responses in the memory of the process, with Caffeine. A `Cache` that has it as `store` reads it directly.
 * Through other blocks, it answers the same calls as any other store (see [[StoreCall]]).
 */
final class MemoryRemote private (val maxBytes: Long, entries: Cache[Key, MemoryRemote.Expiring])
    extends Remote
    with ResponseCache:

  override val remote: Option[Remote] = Some(this)

  override val healthCheck: Check = Check.always

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val calls  = req.body.toList.map(call => call -> keyOf(req, call))
    val answer = req.store.flatMap(_.keep) match
      case None           => getAll(calls.map(_._2)).map(found => StoreCall.answer(calls, found))
      case Some(response) =>
        val StoredResponse(Entry(bytes, bounds, metadata), expiry) = response
        put(calls.head._2, bytes, bounds, expiry.timeLeft, metadata).as(Nil)
    Stream.eval(answer).flatMap(Stream.emits)

  private def keyOf(req: RPCRequest, call: WireRequest): Key =
    Key(req.store.fold("")(_.cacheName), call.method.value, call.params, req.metadata)

  def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
    IO.delay(keys.iterator.flatMap(key => Option(entries.getIfPresent(key)).map(key -> _.entry)).toMap)

  def put(
      key: Key,
      bytes: Array[Byte],
      bounds: (Int, Int),
      ttl: FiniteDuration,
      metadata: Option[Chunk[Byte]] = None
  ): IO[Unit] =
    IO.delay(entries.put(key, MemoryRemote.Expiring(Entry(bytes, bounds, metadata), Duration.ofNanos(ttl.toNanos))))

  def cleanUp: IO[Unit] = IO.delay(entries.cleanUp())

object MemoryRemote:

  private final case class Expiring(entry: Entry, ttl: Duration)

  private val weigher: Weigher[Key, Expiring] = (key, value) =>
    val metaBytes = key.metadata.foldLeft(0L)((acc, kv) => acc + kv._1.length + kv._2.length)
    math.min(Int.MaxValue.toLong, value.entry.bytes.length.toLong + metaBytes).toInt

  private val expiry: Expiry[Key, Expiring] = Expiry.writing((_, value) => value.ttl)

  def resource(desc: RemoteDesc.Memory, ticker: Ticker = Ticker.systemTicker()): Resource[IO, MemoryRemote] =
    Resource.eval(IO.delay(make(desc, ticker)))

  def make(desc: RemoteDesc.Memory, ticker: Ticker = Ticker.systemTicker()): MemoryRemote =
    MemoryRemote(
      desc.maxBytes,
      Caffeine
        .newBuilder()
        .ticker(ticker)
        .expireAfter(expiry)
        .maximumWeight(desc.maxBytes)
        .weigher(weigher)
        .build[Key, Expiring]()
    )
