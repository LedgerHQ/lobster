// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import lobster.CompletedResponse
import lobster.Fixtures.*
import lobster.RemoteClient

class FallbackTest extends munit.CatsEffectSuite {

  private val R1 = CompletedResponse.simpleMock(1)
  private val R2 = CompletedResponse.simpleMock(2)

  private val secondaryHealthyRemote: RemoteMock = RemoteMock(2, healthy = true)
  private val primaryUnhealthyRemote: RemoteMock = RemoteMock(1, healthy = false)
  test("when primary is healthy") {
    val primaryRemote = RemoteMock(1, healthy = true)
    val remote        = Fallback(primary = primaryRemote, secondary = secondaryHealthyRemote)
    RemoteClient(remote)
      .process(someRequest)
      .flatMap(res => IO(assertEquals(res, R1)))
  }

  test("fallback on secondary when primary is not healthy") {
    val remote = Fallback(primary = primaryUnhealthyRemote, secondary = secondaryHealthyRemote)
    RemoteClient(remote)
      .process(someRequest)
      .flatMap(res => IO(assertEquals(res, R2)))
  }

  test("error if both primary and secondary are not healthy") {
    val remote = Fallback(primary = primaryUnhealthyRemote, secondary = RemoteMock(2, healthy = false))
    RemoteClient(remote).process(someRequest).flatMap(res => IO(assert(res.body.nonEmpty)))
  }

  test("healthCheck is healthy if either primary or secondary is healthy") {
    for
      onlyPrimary   <- Fallback(RemoteMock(1, healthy = true), RemoteMock(2, healthy = false)).healthCheck.get
      onlySecondary <- Fallback(RemoteMock(1, healthy = false), RemoteMock(2, healthy = true)).healthCheck.get
      neither       <- Fallback(RemoteMock(1, healthy = false), RemoteMock(2, healthy = false)).healthCheck.get
    yield
      assertEquals(onlyPrimary, true)
      assertEquals(onlySecondary, true)
      assertEquals(neither, false)
  }
}
