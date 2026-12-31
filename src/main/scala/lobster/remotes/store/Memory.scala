// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Resource
import com.github.benmanes.caffeine.cache.Cache
import com.github.benmanes.caffeine.cache.Caffeine
import com.github.benmanes.caffeine.cache.Expiry
import com.github.benmanes.caffeine.cache.Ticker
import com.github.benmanes.caffeine.cache.Weigher
import java.time.Duration
import lobster.desc.StoreStrategyDesc
import lobster.remotes.Store.Entry
import lobster.remotes.Store.Key
import lobster.remotes.StoreInstruments.Result
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.Meter

final class Memory private (
    entries: Cache[Key, Memory.Expiring],
    capacity: Long,
    metrics: StoreInstruments,
    backpressure: StoreBackpressure
) extends StoreStrategy:
  val healthCheck: Check = Check.always

  def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
    metrics.read(keys) {
      backpressure.read(
        IO.delay(keys.iterator.flatMap(key => Option(entries.getIfPresent(key)).map(key -> _.entry)).toMap)
      )
    }

  def put(key: Key, response: => StoredResponse): IO[Unit] =
    metrics.startWrite(key.method).flatMap { write =>
      write(backpressure.permit.use {
        case false => IO.pure(StoreBackpressure.saturated)
        case true  =>
          IO.delay {
            val stored = response
            val ttl    = stored.expiry.timeLeft.toNanos
            if ttl <= 0 then Result.Skipped("expired")
            else
              stored.entry match
                case None        => Result.Skipped("invalid")
                case Some(entry) =>
                  val weight = Memory.weight(key, entry)
                  if weight > capacity || weight > Int.MaxValue then Result.Skipped("capacity")
                  else if !entry.valid then Result.Skipped("invalid")
                  else
                    entries.put(key, Memory.Expiring(entry.compact, Duration.ofNanos(ttl), weight.toInt))
                    Result.Stored
          }
      })
    }

object Memory:
  private final case class Expiring(entry: Entry, ttl: Duration, weight: Int)

  private def weight(key: Key, entry: Entry): Long =
    val metaBytes = key.metadata.foldLeft(0L)((acc, kv) => acc + kv._1.length + kv._2.length)
    entry.weight + metaBytes

  private val weigher: Weigher[Key, Expiring] = (_, value) => value.weight
  private val expiry: Expiry[Key, Expiring]   = Expiry.writing((_, value) => value.ttl)

  def resource(
      desc: StoreStrategyDesc.Memory,
      ticker: Ticker = Ticker.systemTicker(),
      name: String = "memory",
      meter: Meter[IO] = Meter.noop[IO],
      backpressure: StoreBackpressure = StoreBackpressure.unlimited
  ): Resource[IO, Memory] =
    val tags = Attributes(Attribute("remote.name", name), Attribute("strategy", "memory"))
    Resource.eval(StoreInstruments.init(meter, tags).map(metrics => build(desc, ticker, metrics, backpressure)))

  def make(desc: StoreStrategyDesc.Memory, ticker: Ticker = Ticker.systemTicker()): Memory =
    build(desc, ticker, StoreInstruments.noop, StoreBackpressure.unlimited)

  private def build(
      desc: StoreStrategyDesc.Memory,
      ticker: Ticker,
      metrics: StoreInstruments,
      backpressure: StoreBackpressure
  ): Memory =
    Memory(
      Caffeine
        .newBuilder()
        .ticker(ticker)
        .expireAfter(expiry)
        .maximumWeight(desc.maxBytes)
        .weigher(weigher)
        .build[Key, Expiring](),
      desc.maxBytes,
      metrics,
      backpressure
    )
