package lobster.remotes

import cats.effect.IO
import cats.syntax.all.*
import lobster.CompiledResponse
import lobster.Fixtures.*
import lobster.RemoteClient
import lobster.events.Event
import lobster.events.EventBus

class FallbackTest extends munit.CatsEffectSuite {

  val R1 = CompiledResponse.simpleMock(1).some
  val R2 = CompiledResponse.simpleMock(2).some

  given (Event => IO[Unit]) = EventBus.noopPublish
  test("when primary is healthy") {
    val remote = Fallback(primary = RemoteMock(1, healthy = true), secondary = RemoteMock(2, healthy = true))
    RemoteClient(remote).process(someRequest).flatMap(res => IO(assertEquals(res, R1)))
  }

  test("fallback on secondary when primary is not healthy") {
    val remote = Fallback(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = true))
    RemoteClient(remote).process(someRequest).flatMap(res => IO(assertEquals(res, R2)))
  }

  test("error if both primary and secondary are not healthy") {
    val remote = Fallback(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = false))
    RemoteClient(remote).process(someRequest).flatMap(res => IO(assertEquals(res, None)))
  }
}
