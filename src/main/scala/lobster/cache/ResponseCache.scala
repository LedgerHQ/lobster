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
import io.circe.Json
import java.lang.Long as JLong
import lobster.desc.CacheDesc
import scala.concurrent.duration.FiniteDuration

trait ResponseCache:
  def get(key: Long): IO[Option[Json]]
  def put(key: Long, response: Json, ttl: FiniteDuration): IO[Unit]
  def cleanUp: IO[Unit]

object ResponseCache:

  final case class Entry(response: Json, ttlNanos: Long, weight: Int)

  def of(desc: CacheDesc): Resource[IO, ResponseCache] =
    Resource.eval(IO.delay(make(desc)))

  /**
   * Synchronous constructor — Caffeine has no resource lifecycle to manage.
   */
  def make(desc: CacheDesc): ResponseCache = build(desc, Ticker.systemTicker())

  /**
   * Test-only: provide a custom Ticker (e.g., a fake ticker) for deterministic TTL/eviction tests.
   */
  def withTicker(desc: CacheDesc, ticker: Ticker): Resource[IO, ResponseCache] =
    Resource.eval(IO.delay(build(desc, ticker)))

  private def build(desc: CacheDesc, ticker: Ticker): ResponseCache =
    val expiry = new Expiry[JLong, Entry]:
      def expireAfterCreate(key: JLong, value: Entry, currentTime: Long): Long                   = value.ttlNanos
      def expireAfterUpdate(key: JLong, value: Entry, currentTime: Long, currentDur: Long): Long =
        value.ttlNanos
      def expireAfterRead(key: JLong, value: Entry, currentTime: Long, currentDur: Long): Long =
        currentDur

    val weigher: Weigher[JLong, Entry] = (_, entry) => entry.weight

    val underlying = Caffeine
      .newBuilder()
      .ticker(ticker)
      .expireAfter(expiry)
      .maximumWeight(desc.maxBytes)
      .weigher(weigher)
      .build[JLong, Entry]()

    new ResponseCache:
      def get(key: Long): IO[Option[Json]] =
        IO.delay(Option(underlying.getIfPresent(JLong.valueOf(key))).map(_.response))

      def put(key: Long, response: Json, ttl: FiniteDuration): IO[Unit] =
        IO.delay {
          val bytes = response.noSpaces.getBytes("UTF-8").length
          underlying.put(JLong.valueOf(key), Entry(response, ttl.toNanos, bytes))
        }

      def cleanUp: IO[Unit] = IO.delay(underlying.cleanUp())
