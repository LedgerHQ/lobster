// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.cache

import cats.effect.IO
import cats.effect.Resource
import com.github.benmanes.caffeine.cache.Caffeine
import com.github.benmanes.caffeine.cache.Expiry
import com.github.benmanes.caffeine.cache.Ticker
import com.github.benmanes.caffeine.cache.Weigher
import fs2.Chunk
import io.circe.Json
import java.time.Duration
import lobster.desc.MemoryConnectorDesc
import scala.concurrent.duration.FiniteDuration

/**
 * One storage connector behind [[CachePolicies]]. Callers wait for `getAll` and `put`, so an implementation
 * that does I/O must bound its own latency. A failure is never fatal: reads count as misses and
 * writes are dropped.
 */
trait ResponseCache:
  def maxBytes: Long

  /**
   * Looks up all `keys` at once and returns only the ones present.
   */
  def getAll(keys: List[ResponseCache.Key]): IO[Map[ResponseCache.Key, ResponseCache.Entry]]

  /**
   * Stores one response. An entry without `ttl` does not expire.
   */
  def put(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      bounds: (Int, Int),
      ttl: Option[FiniteDuration],
      metadata: Option[Chunk[Byte]] = None
  ): IO[Unit]
  def cleanUp: IO[Unit]

object ResponseCache:

  /**
   * Cache lookup key: isolates entries per `Cache` remote and per RPC call shape. `cacheName` comes from
   * the configuration, so every process running the same topology computes the same key.
   */
  final case class Key(
      cacheName: String,
      method: String,
      params: Option[Json],
      metadata: Map[String, String] = Map.empty
  )

  /**
   * `bounds` is the position of the request id in `bytes`, to replace it by the id of the caller.
   */
  final case class Entry(
      bytes: Array[Byte],
      bounds: (Int, Int),
      metadata: Option[Chunk[Byte]] = None
  )

  private final case class Expiring(entry: Entry, lifetime: Duration)

  private val weigher: Weigher[Key, Expiring] = (key, value) =>
    val metaBytes = key.metadata.foldLeft(0L)((acc, kv) => acc + kv._1.length + kv._2.length)
    math.min(Int.MaxValue.toLong, value.entry.bytes.length.toLong + metaBytes).toInt

  def memory(desc: MemoryConnectorDesc): Resource[IO, ResponseCache] =
    Resource.eval(IO.delay(make(desc)))

  def make(desc: MemoryConnectorDesc, ticker: Ticker = Ticker.systemTicker()): ResponseCache =
    val expiry: Expiry[Key, Expiring] = Expiry.writing((_, value) => value.lifetime)
    val underlying                    = Caffeine
      .newBuilder()
      .ticker(ticker)
      .expireAfter(expiry)
      .maximumWeight(desc.maxTotalSize.bytes)
      .weigher(weigher)
      .build[Key, Expiring]()
    new ResponseCache:
      val maxBytes: Long                               = desc.maxTotalSize.bytes
      def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
        IO.delay(keys.iterator.flatMap(key => Option(underlying.getIfPresent(key)).map(key -> _.entry)).toMap)
      def put(
          key: Key,
          bytes: Array[Byte],
          bounds: (Int, Int),
          ttl: Option[FiniteDuration],
          metadata: Option[Chunk[Byte]] = None
      ): IO[Unit] =
        IO.delay {
          val lifetime = Duration.ofNanos(ttl.fold(Long.MaxValue)(_.toNanos))
          underlying.put(key, Expiring(Entry(bytes, bounds, metadata), lifetime))
        }
      def cleanUp: IO[Unit] = IO.delay(underlying.cleanUp())

  /**
   * Test-only: provide a custom Ticker (e.g., a fake ticker) for deterministic TTL/eviction tests.
   */
  def withTicker(desc: MemoryConnectorDesc, ticker: Ticker): Resource[IO, ResponseCache] =
    Resource.eval(IO.delay(make(desc, ticker)))
