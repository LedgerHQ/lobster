// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.cache

import cats.effect.IO
import cats.effect.Resource
import fs2.Chunk
import io.circe.Json
import java.util.LinkedHashMap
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

  trait Ticker:
    def read(): Long

  object Ticker:
    val systemTicker: Ticker = new Ticker:
      override def read(): Long = System.nanoTime()

  /**
   * Cache lookup key: isolates entries per [[lobster.remotes.Cached]] instance and per RPC call shape.
   */
  final case class Key(nodeId: Int, method: String, params: Option[Json])

  final case class Entry(
      bytes: Array[Byte],
      originalId: RequestID,
      bounds: (Int, Int),
      expiresAtNanos: Long,
      weight: Int,
      metadata: Option[Chunk[Byte]] = None
  )

  private final class LruResponseCache(val maxBytes: Long, ticker: Ticker) extends ResponseCache:
    private val map               = new LinkedHashMap[Key, Entry](16, 0.75f, true)
    private var currentWeight     = 0L
    private var evictionCountVal  = 0L
    private var evictionWeightVal = 0L

    def evictionCount: Long  = synchronized(evictionCountVal)
    def evictionWeight: Long = synchronized(evictionWeightVal)

    private def evictExpiredLocked(now: Long): Unit =
      val it = map.entrySet().iterator()
      while it.hasNext do
        val e = it.next().getValue
        if now - e.expiresAtNanos >= 0L then
          it.remove()
          currentWeight -= e.weight
          evictionCountVal += 1L
          evictionWeightVal += e.weight

    private def evictOverWeightLocked(): Unit =
      val it = map.entrySet().iterator()
      while currentWeight > maxBytes && it.hasNext do
        val e = it.next().getValue
        it.remove()
        currentWeight -= e.weight
        evictionCountVal += 1L
        evictionWeightVal += e.weight

    override def get(key: Key): IO[Option[Entry]] = IO.delay {
      val now = ticker.read()
      synchronized {
        val entry = map.get(key)
        if entry == null then None
        else if now - entry.expiresAtNanos >= 0L then
          map.remove(key)
          currentWeight -= entry.weight
          evictionCountVal += 1L
          evictionWeightVal += entry.weight
          None
        else Some(entry)
      }
    }

    override def put(
        key: Key,
        bytes: Array[Byte],
        id: RequestID,
        bounds: (Int, Int),
        ttl: FiniteDuration,
        metadata: Option[Chunk[Byte]] = None
    ): IO[Unit] = IO.delay {
      val weight = bytes.length
      val now    = ticker.read()
      synchronized {
        if weight.toLong > maxBytes then
          evictionCountVal += 1L
          evictionWeightVal += weight
        else
          val prev = map.put(key, Entry(bytes, id, bounds, now + ttl.toNanos, weight, metadata))
          if prev != null then currentWeight -= prev.weight
          currentWeight += weight
          if currentWeight > maxBytes then
            evictExpiredLocked(now)
            evictOverWeightLocked()
      }
    }

    override def cleanUp: IO[Unit] = IO.delay {
      val now = ticker.read()
      synchronized {
        evictExpiredLocked(now)
        evictOverWeightLocked()
      }
    }

  def of(desc: CacheDesc, name: String, meter: Meter[IO]): Resource[IO, ResponseCache] =
    build(desc, name, Ticker.systemTicker, meter)

  /**
   * Synchronous constructor — no OTel metrics registered.
   */
  def make(desc: CacheDesc): ResponseCache =
    new LruResponseCache(desc.maxBytes, Ticker.systemTicker)

  /**
   * Test-only: provide a custom Ticker (e.g., a fake ticker) for deterministic TTL/eviction tests.
   */
  def withTicker(desc: CacheDesc, name: String, ticker: Ticker, meter: Meter[IO]): Resource[IO, ResponseCache] =
    build(desc, name, ticker, meter)

  private def build(desc: CacheDesc, name: String, ticker: Ticker, meter: Meter[IO]): Resource[IO, ResponseCache] =
    val cache = new LruResponseCache(desc.maxBytes, ticker)
    for
      _ <- meter
        .observableGauge[Long]("lobster_cache_evictions")
        .withDescription("Cumulative evicted entries since process start")
        .withUnit("{entry}")
        .createWithCallback(obs =>
          IO.delay(cache.evictionCount)
            .flatMap(obs.record(_, Attribute("remote.name", name), Attribute("layer", "backend")))
        )
      _ <- meter
        .observableGauge[Long]("lobster_cache_eviction_weight")
        .withDescription("Cumulative evicted weight in bytes since process start")
        .withUnit("B")
        .createWithCallback(obs =>
          IO.delay(cache.evictionWeight)
            .flatMap(obs.record(_, Attribute("remote.name", name), Attribute("layer", "backend")))
        )
    yield cache
