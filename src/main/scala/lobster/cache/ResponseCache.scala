// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.cache

import cats.effect.IO
import fs2.Chunk
import io.circe.Json
import lobster.Remote
import scala.concurrent.duration.FiniteDuration

/**
 * Storage behind [[lobster.remotes.Cached]]. Callers wait for `getAll` and `put`, so an implementation
 * that does I/O must bound its own latency. A failure is never fatal: reads count as misses and
 * writes are dropped.
 */
trait ResponseCache:
  def maxBytes: Long

  /**
   * The remote that has the responses.
   */
  def remote: Option[Remote] = None

  /**
   * Looks up all `keys` at once and returns only the ones present.
   */
  def getAll(keys: List[ResponseCache.Key]): IO[Map[ResponseCache.Key, ResponseCache.Entry]]
  def put(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      bounds: (Int, Int),
      ttl: FiniteDuration,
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
