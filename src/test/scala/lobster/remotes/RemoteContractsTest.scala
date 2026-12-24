// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import cats.effect.Resource
import lobster.*
import lobster.cache.ResponseCache
import lobster.desc.ByteSize
import lobster.desc.MemoryConnectorDesc
import scala.concurrent.duration.*

class FallbackContractTest extends RemoteContractSuite:
  protected val contractName: String                            = "Fallback"
  protected def wrapRemote(inner: Remote): Resource[IO, Remote] =
    Resource.pure(new Fallback(inner, Fixtures.RemoteMock(2, healthy = true)))

class FailoverContractTest extends RemoteContractSuite:
  protected val contractName: String                            = "Failover"
  protected def wrapRemote(inner: Remote): Resource[IO, Remote] =
    Resource.pure(Failover(inner, Fixtures.RemoteMock(2, healthy = true), mode = FailoverHealthMode.Any))

class RewriteContractTest extends RemoteContractSuite:
  protected val contractName: String                            = "Rewrite"
  protected def wrapRemote(inner: Remote): Resource[IO, Remote] =
    Resource.pure(
      new Rewrite(
        inner,
        Map(
          RpcMethod("eth_blockNumber") -> RpcMethod("eth_blockNumber_rewritten"),
          RpcMethod("eth_chainId")     -> RpcMethod("eth_chainId_rewritten")
        )
      )
    )

class MethodFilterContractTest extends RemoteContractSuite:
  protected val contractName: String                            = "MethodFilter"
  protected def wrapRemote(inner: Remote): Resource[IO, Remote] =
    Resource.pure(MethodFilter(inner, MethodFilterMode.Allow, List("eth_.*")))

class CachedContractTest extends RemoteContractSuite:
  protected val contractName: String                            = "Cached"
  protected def wrapRemote(inner: Remote): Resource[IO, Remote] =
    Resource
      .eval(IO.delay(ResponseCache.make(MemoryConnectorDesc(ByteSize(1024 * 1024)))))
      .flatMap(cache => Cached.resource(inner, Fixtures.cacheAll(cache, 10.seconds), "cached-contract"))
