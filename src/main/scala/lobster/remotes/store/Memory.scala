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

final class Memory private (private val entries: Cache[Key, Memory.Expiring], capacity: Long, metrics: StoreInstruments)
    extends StoreStrategy:
  val healthCheck: Check = Check.always

  def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
    metrics.read(keys)(
      IO.delay(keys.iterator.flatMap(key => Option(entries.getIfPresent(key)).map(key -> _.entry)).toMap)
    )

  def put(key: Key, response: StoredResponse): IO[Unit] =
    metrics.startWrite(key.method, response.entry.bytes.length).flatMap { write =>
      write(IO.delay {
        val ttl = response.expiry.timeLeft.toNanos
        if ttl <= 0 then Result.Expired
        else
          val weight = Memory.weight(key, response.entry)
          if weight > capacity || weight > Int.MaxValue then Result.Capacity
          else
            entries.put(key, Memory.Expiring(response.entry, Duration.ofNanos(ttl), weight.toInt))
            Result.Stored
      })
    }

object Memory:
  private final case class Expiring(entry: Entry, ttl: Duration, weight: Int)

  private def weight(key: Key, entry: Entry): Long =
    val metaBytes = key.metadata.foldLeft(0L)((acc, kv) => acc + kv._1.length + kv._2.length)
    entry.bytes.length.toLong + entry.metadata.fold(0)(_.size) + metaBytes

  private val weigher: Weigher[Key, Expiring] = (_, value) => value.weight
  private val expiry: Expiry[Key, Expiring]   = Expiry.writing((_, value) => value.ttl)

  def resource(
      desc: StoreStrategyDesc.Memory,
      ticker: Ticker = Ticker.systemTicker(),
      name: String = "memory",
      meter: Meter[IO] = Meter.noop[IO]
  ): Resource[IO, Memory] =
    val tags = Attributes(Attribute("remote.name", name), Attribute("strategy", "memory"))
    for
      metrics <- Resource.eval(StoreInstruments.init(meter, tags))
      memory  <- Resource.eval(IO.delay(build(desc, ticker, metrics)))
      _       <- meter
        .observableGauge[Long]("lobster_store_memory_bytes")
        .withDescription("Current eviction weight of the memory store")
        .withUnit("By")
        .createWithCallback { obs =>
          IO.blocking(memory.entries.policy().eviction().get().weightedSize().orElse(0L)).flatMap(obs.record(_, tags))
        }
    yield memory

  def make(desc: StoreStrategyDesc.Memory, ticker: Ticker = Ticker.systemTicker()): Memory =
    build(desc, ticker, StoreInstruments.noop)

  private def build(desc: StoreStrategyDesc.Memory, ticker: Ticker, metrics: StoreInstruments): Memory =
    Memory(
      Caffeine
        .newBuilder()
        .ticker(ticker)
        .expireAfter(expiry)
        .maximumWeight(desc.maxBytes)
        .weigher(weigher)
        .build[Key, Expiring](),
      desc.maxBytes,
      metrics
    )
