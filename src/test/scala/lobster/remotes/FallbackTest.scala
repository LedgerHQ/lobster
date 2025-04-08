package lobster.remotes

import cats.effect.IO
import lobster.Fixtures.*
import lobster.HttpResponse
import lobster.events.Event
import lobster.events.EventBus

class FallbackTest extends munit.CatsEffectSuite {
  given (Event => IO[Unit]) = EventBus.noopPublish
  test("when primary is healthy") {
    val actual =
      Fallback(primary = RemoteMock(1, healthy = true), secondary = RemoteMock(2, healthy = true)).apply(someRequest)
    assertIO(actual.value, R(1))
  }

  test("fallback on secondary when primary is not healthy") {
    val actual =
      Fallback(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = true)).apply(someRequest)
    assertIO(actual.value, R(2))
  }

  test("error if both primary and secondary are not healthy") {
    val actual =
      Fallback(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = false)).apply(someRequest)
    assertIO(actual.value, None)
  }
}
