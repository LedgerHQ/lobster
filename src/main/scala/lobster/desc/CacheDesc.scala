// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Same shape as eRPC's `evmJsonRpcCache`: `connectors` say where responses are stored, `policies` say which
 * responses go to which connector and for how long. Without a matching policy, nothing is stored.
 */
final case class CacheDesc(
    connectors: List[CacheConnectorDesc] = Nil,
    policies: List[CachePolicyDesc] = Nil
)

enum CacheDriver(val name: String):
  case Memory extends CacheDriver("memory")

final case class CacheConnectorDesc(
    driver: CacheDriver,
    id: Option[String] = None,
    memory: MemoryConnectorDesc = MemoryConnectorDesc()
):
  def connectorId: String = id.getOrElse(s"cache-${driver.name}")

final case class MemoryConnectorDesc(maxTotalSize: ByteSize = MemoryConnectorDesc.DefaultMaxTotalSize)

object MemoryConnectorDesc:
  val DefaultMaxTotalSize: ByteSize = ByteSize(64L * 1024L * 1024L)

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
