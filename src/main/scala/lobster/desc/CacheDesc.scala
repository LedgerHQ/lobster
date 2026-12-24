// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.*

/**
 * Same shape as eRPC's `evmJsonRpcCache`: `connectors` say where responses are stored, `policies` say which
 * responses go to which connector and for how long. Without a matching policy, nothing is stored.
 *
 * `network` names the chain, such as `evm:1`. It separates the entries of Lobster instances that share a database.
 */
final case class CacheDesc(
    connectors: List[CacheConnectorDesc] = Nil,
    policies: List[CachePolicyDesc] = Nil,
    network: Option[String] = None
)

enum CacheDriver(val name: String):
  case Memory     extends CacheDriver("memory")
  case Postgresql extends CacheDriver("postgresql")

final case class CacheConnectorDesc(
    driver: CacheDriver,
    id: Option[String] = None,
    memory: MemoryConnectorDesc = MemoryConnectorDesc(),
    postgresql: Option[PostgresqlConnectorDesc] = None
):
  def connectorId: String = id.getOrElse(s"cache-${driver.name}")

final case class MemoryConnectorDesc(maxTotalSize: ByteSize = MemoryConnectorDesc.DefaultMaxTotalSize)

object MemoryConnectorDesc:
  val DefaultMaxTotalSize: ByteSize = ByteSize(64L * 1024L * 1024L)

/**
 * Same fields and defaults as eRPC. Without a password in `connectionUri`, `PGPASSWORD` is used.
 */
final case class PostgresqlConnectorDesc(
    connectionUri: PostgresUri,
    table: String = "lobster_cache",
    minConns: Int = 4,
    maxConns: Int = 32,
    initTimeout: FiniteDuration = 5.seconds,
    getTimeout: FiniteDuration = 1.second,
    setTimeout: FiniteDuration = 2.seconds,
    skipSchemaSetup: Boolean = false // for a role that cannot create the table: no cleanup either
)

/**
 * What a policy does with an empty result (`[]`, `{}` or `""`). `result: null` is never cached.
 */
enum CacheEmptyMode(val name: String):
  case Ignore extends CacheEmptyMode("ignore")
  case Allow  extends CacheEmptyMode("allow")
  case Only   extends CacheEmptyMode("only")

enum CacheAppliesTo(val name: String):
  case Both extends CacheAppliesTo("both")
  case Get  extends CacheAppliesTo("get")
  case Set  extends CacheAppliesTo("set")

final case class CachePolicyDesc(
    connector: String,
    methods: List[RegexPattern] = List(RegexPattern.Any),
    params: List[ParamPattern] = Nil,
    empty: CacheEmptyMode = CacheEmptyMode.Ignore,
    appliesTo: CacheAppliesTo = CacheAppliesTo.Both,
    minItemSize: Option[ByteSize] = None,
    maxItemSize: Option[ByteSize] = None,
    ttl: FiniteDuration = Duration.Zero // 0 = no expiry
)
