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

final class Memory private (entries: Cache[Key, Memory.Expiring], capacity: Long) extends StoreStrategy:
  val healthCheck: Check = Check.always

  def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
    IO.delay(keys.iterator.flatMap(key => Option(entries.getIfPresent(key)).map(key -> _.entry)).toMap)

  def put(key: Key, response: StoredResponse): IO[Unit] = IO.delay {
    val ttl = response.expiry.timeLeft.toNanos
    if ttl > 0 then
      val weight = Memory.weight(key, response.entry)
      if weight <= capacity && weight <= Int.MaxValue then
        entries.put(key, Memory.Expiring(response.entry, Duration.ofNanos(ttl), weight.toInt))
  }

object Memory:
  private final case class Expiring(entry: Entry, ttl: Duration, weight: Int)

  private def weight(key: Key, entry: Entry): Long =
    val metaBytes = key.metadata.foldLeft(0L)((acc, kv) => acc + kv._1.length + kv._2.length)
    entry.bytes.length.toLong + entry.upstream.fold(0L)(name => 2L * name.length) + metaBytes

  private val weigher: Weigher[Key, Expiring] = (_, value) => value.weight
  private val expiry: Expiry[Key, Expiring]   = Expiry.writing((_, value) => value.ttl)

  def resource(desc: StoreStrategyDesc.Memory, ticker: Ticker = Ticker.systemTicker()): Resource[IO, Memory] =
    Resource.eval(IO.delay(make(desc, ticker)))

  def make(desc: StoreStrategyDesc.Memory, ticker: Ticker = Ticker.systemTicker()): Memory =
    Memory(
      Caffeine
        .newBuilder()
        .ticker(ticker)
        .expireAfter(expiry)
        .maximumWeight(desc.maxBytes)
        .weigher(weigher)
        .build[Key, Expiring](),
      desc.maxBytes
    )
