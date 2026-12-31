// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import lobster.remotes.Store.Hit
import lobster.remotes.Store.Key
import scala.concurrent.duration.Deadline

final case class StoredResponse(entry: Option[Store.Entry], expiry: Deadline)

object StoredResponse:
  def apply(entry: Store.Entry, expiry: Deadline): StoredResponse = StoredResponse(Some(entry), expiry)

trait StoreStrategy:
  def healthCheck: Check
  // Cached supplies distinct keys in first-occurrence order for the batch read budget.
  def getAll(keys: List[Key]): IO[Map[Key, Hit]]
  // Evaluate once after admission, before queuing the write. A rejected write need not compact the frames.
  def put(key: Key, response: => StoredResponse): IO[Unit]
