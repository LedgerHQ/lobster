package lobster

import cats.effect.IO
import io.circe.Json
import lobster.Fixtures.*

class FallbackTest extends munit.CatsEffectSuite {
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
