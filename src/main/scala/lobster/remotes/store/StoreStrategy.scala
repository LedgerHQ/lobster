// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import lobster.remotes.Store.Entry
import lobster.remotes.Store.Key
import scala.concurrent.duration.Deadline

final case class StoredResponse(entry: Store.Entry, expiry: Deadline)

trait StoreStrategy:
  def healthCheck: Check
  // Store supplies distinct keys in first-occurrence order for the batch read budget.
  def getAll(keys: List[Key]): IO[Map[Key, Entry]]
  def put(key: Key, response: StoredResponse): IO[Unit]
