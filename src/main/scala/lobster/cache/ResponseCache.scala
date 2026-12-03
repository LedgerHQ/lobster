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
import lobster.RequestID
import lobster.desc.CacheDesc
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.FiniteDuration

trait ResponseCache:
  def maxBytes: Long
  def get(key: ResponseCache.Key): IO[Option[ResponseCache.Entry]]
  def put(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      id: RequestID,
      bounds: (Int, Int),
      ttl: FiniteDuration,
      metadata: Option[Chunk[Byte]] = None
  ): IO[Unit]
  def cleanUp: IO[Unit]

object ResponseCache:

  /**
   * Cache lookup key: isolates entries per [[lobster.remotes.Cached]] instance and per RPC call shape.
   */
  final case class Key(
      nodeId: Int,
      method: String,
      params: Option[Json],
      metadata: Map[String, String] = Map.empty
  )

  final case class Entry(
      bytes: Array[Byte],
      originalId: RequestID,
      bounds: (Int, Int),
      ttlNanos: Duration,
      weight: Int,
      metadata: Option[Chunk[Byte]] = None
  )

  private val weigher: Weigher[Key, Entry] = (key, entry) =>
    val metaBytes = key.metadata.foldLeft(0L)((acc, kv) => acc + kv._1.length + kv._2.length)
    math.min(Int.MaxValue.toLong, entry.weight.toLong + metaBytes).toInt

  def of(desc: CacheDesc, name: String, meter: Meter[IO]): Resource[IO, ResponseCache] =
    build(desc, name, Ticker.systemTicker(), meter)

  /**
   * Synchronous constructor — no OTel metrics registered.
   */
  def make(desc: CacheDesc): ResponseCache =
    val expiry: Expiry[Key, Entry] = Expiry.writing((_, value) => value.ttlNanos)
    val underlying                 = Caffeine
      .newBuilder()
      .ticker(Ticker.systemTicker())
      .expireAfter(expiry)
      .maximumWeight(desc.maxBytes)
      .weigher(weigher)
      .build[Key, Entry]()
    new ResponseCache:
      val maxBytes: Long                   = desc.maxBytes
      def get(key: Key): IO[Option[Entry]] = IO.delay(Option(underlying.getIfPresent(key)))
      def put(
          key: Key,
          bytes: Array[Byte],
          id: RequestID,
          bounds: (Int, Int),
          ttl: FiniteDuration,
          metadata: Option[Chunk[Byte]] = None
      ): IO[Unit] =
        IO.delay {
          underlying.put(key, Entry(bytes, id, bounds, Duration.ofNanos(ttl.toNanos), bytes.length, metadata))
        }
      def cleanUp: IO[Unit] = IO.delay(underlying.cleanUp())

  /**
   * Test-only: provide a custom Ticker (e.g., a fake ticker) for deterministic TTL/eviction tests.
   */
  def withTicker(desc: CacheDesc, name: String, ticker: Ticker, meter: Meter[IO]): Resource[IO, ResponseCache] =
    build(desc, name, ticker, meter)

  private def build(desc: CacheDesc, name: String, ticker: Ticker, meter: Meter[IO]): Resource[IO, ResponseCache] =
    val expiry: Expiry[Key, Entry] = Expiry.writing((_, value) => value.ttlNanos)
    Resource
      .eval(IO.delay {
        Caffeine
          .newBuilder()
          .ticker(ticker)
          .expireAfter(expiry)
          .maximumWeight(desc.maxBytes)
          .weigher(weigher)
          .recordStats()
          .build[Key, Entry]()
      })
      .flatMap { underlying =>
        val cache: ResponseCache = new ResponseCache:
          val maxBytes: Long                   = desc.maxBytes
          def get(key: Key): IO[Option[Entry]] = IO.delay(Option(underlying.getIfPresent(key)))
          def put(
              key: Key,
              bytes: Array[Byte],
              id: RequestID,
              bounds: (Int, Int),
              ttl: FiniteDuration,
              metadata: Option[Chunk[Byte]] = None
          ): IO[Unit] =
            IO.delay {
              underlying.put(key, Entry(bytes, id, bounds, Duration.ofNanos(ttl.toNanos), bytes.length, metadata))
            }
          def cleanUp: IO[Unit] = IO.delay(underlying.cleanUp())

        // Hits and misses are reported per method by lobster_remote_cache_hit_number, in Cached.
        for
          _ <- meter
            .observableGauge[Long]("lobster_cache_evictions")
            .withDescription("Cumulative evicted entries since process start")
            .withUnit("{entry}")
            .createWithCallback(obs =>
              IO.delay(underlying.stats().evictionCount())
                .flatMap(obs.record(_, Attribute("remote.name", name), Attribute("layer", "backend")))
            )
          _ <- meter
            .observableGauge[Long]("lobster_cache_eviction_weight")
            .withDescription("Cumulative evicted weight in bytes since process start")
            .withUnit("B")
            .createWithCallback(obs =>
              IO.delay(underlying.stats().evictionWeight())
                .flatMap(obs.record(_, Attribute("remote.name", name), Attribute("layer", "backend")))
            )
        yield cache
      }
