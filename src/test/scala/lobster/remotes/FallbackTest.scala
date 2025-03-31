package lobster.remotes

import cats.effect.IO
import lobster.Error
import lobster.Fixtures.*
import lobster.events.Event
import lobster.events.EventBus

class FallbackTest extends munit.CatsEffectSuite {
  given (Event => IO[Unit]) = EventBus.noopPublish
  test("when primary is healthy") {
    val actual =
      Fallback(primary = RemoteMock(1, healthy = true), secondary = RemoteMock(2, healthy = true)).apply(someRequest)
    assertIO(actual, R(1))
  }

  test("fallback on secondary when primary is not healthy") {
    val actual =
      Fallback(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = true)).apply(someRequest)
    assertIO(actual, R(2))
  }

  test("error if both primary and secondary are not healthy") {
    val actual =
      Fallback(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = false)).apply(someRequest)
    assertIO(actual, Error.NoRemoteAvailable)
  }
}
