// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.syntax.all.*
import lobster.remotes.Store.Entry
import lobster.remotes.Store.Key
import scala.concurrent.duration.Deadline

final case class StoredResponse(entry: Store.Entry, expiry: Deadline)

trait StoreStrategy:
  def healthCheck: Check
  // Cached supplies distinct keys in first-occurrence order for the batch read budget.
  def getAll(keys: List[Key]): IO[Map[Key, Entry]]
  // Evaluate once after admission, before queuing the write. A rejected write need not compact the frames.
  def put(key: Key, response: => StoredResponse): IO[Unit]

/**
 * A refusal skips storage. The caller still receives the upstream response.
 */
final class StoreBackpressure(
    store: StoreStrategy,
    strategy: BackpressureStrategy,
    instruments: BackpressureInstruments = BackpressureInstruments.noop
) extends StoreStrategy:
  def healthCheck: Check = store.healthCheck

  def getAll(keys: List[Key]): IO[Map[Key, Entry]] =
    strategy.acquire(keys.size.toLong).flatMap {
      case Admission.Admitted    => store.getAll(keys)
      case Admission.Rejected(_) => keys.traverse_(key => instruments.recordRejected(key.method)).as(Map.empty)
    }

  def put(key: Key, response: => StoredResponse): IO[Unit] =
    strategy.acquire(1L).flatMap {
      case Admission.Admitted    => store.put(key, response)
      case Admission.Rejected(_) => instruments.recordRejected(key.method)
    }
