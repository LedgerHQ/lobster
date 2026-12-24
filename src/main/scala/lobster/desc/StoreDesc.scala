// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.*

/**
 * A place that keeps the responses of `Cache` remotes. Unlike a remote, a store cannot answer a request that it
 * has not seen before.
 */
sealed trait StoreDesc

object StoreDesc:

  /**
   * `network` names the chain, such as `evm:1`. It separates the entries of Lobster instances that share a database.
   * Without a password in `connectionUri`, `PGPASSWORD` is used. Without `maxBytes`, only `ttl` limits the table.
   */
  final case class Postgresql(
      connectionUri: PostgresUri,
      network: String,
      table: String = "lobster_cache",
      minConns: Int = 4,
      maxConns: Int = 32,
      maxBytes: Option[Long] = None,
      initTimeout: FiniteDuration = 5.seconds,
      getTimeout: FiniteDuration = 1.second,
      setTimeout: FiniteDuration = 2.seconds,
      skipSchemaSetup: Boolean = false // for a role that cannot create the table: no cleanup either
  ) extends StoreDesc
