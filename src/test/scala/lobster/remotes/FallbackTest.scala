package lobster.remotes

import cats.effect.IO
import cats.syntax.all.*
import lobster.CompletedResponse
import lobster.Fixtures.*
import lobster.RemoteClient

class FallbackTest extends munit.CatsEffectSuite {

  private val R1 = CompletedResponse.simpleMock(1).some
  private val R2 = CompletedResponse.simpleMock(2).some

  private val secondaryHealthyRemote: RemoteMock = RemoteMock(2, healthy = true)
  private val primaryUnhealthyRemote: RemoteMock = RemoteMock(1, healthy = false)
  test("when primary is healthy") {
    val primaryRemote = RemoteMock(1, healthy = true)
    val remote        = Fallback(primary = primaryRemote, secondary = secondaryHealthyRemote)
    RemoteClient(remote)
      .process(someRequest)
      .flatMap(res => IO(assertEquals(res, R1.map(_.copy(backendNames = Set(primaryRemote.uri))))))
  }

  test("fallback on secondary when primary is not healthy") {
    val remote = Fallback(primary = primaryUnhealthyRemote, secondary = secondaryHealthyRemote)
    RemoteClient(remote)
      .process(someRequest)
      .flatMap(res => IO(assertEquals(res, R2.map(_.copy(backendNames = Set(secondaryHealthyRemote.uri))))))
  }

  test("error if both primary and secondary are not healthy") {
    val remote = Fallback(primary = primaryUnhealthyRemote, secondary = RemoteMock(2, healthy = false))
    RemoteClient(remote).process(someRequest).flatMap(res => IO(assertEquals(res, None)))
  }
}
