package lobster.remotes

import cats.effect.IO
import lobster.Fixtures.*
import lobster.HttpResponse
import lobster.events.Event
import lobster.events.EventBus
import scala.collection.immutable.HashSet

class FallbackTest extends munit.CatsEffectSuite {

  def assertResponse(obtained: Option[HttpResponse], expected: Option[HttpResponse]): IO[Unit] = {
    (obtained, expected) match
      case (None, None)           => IO.unit
      case (None, Some(_))        => IO(fail("Expected a response but got None"))
      case (Some(response), None) => IO(fail(s"Expected None but got a response: $response"))
      case (Some(obtained), Some(expected)) =>
        assertEquals(obtained.statusCode, expected.statusCode)
        for
          obtained <- obtained.body.compile.to(HashSet)
          expected <- expected.body.compile.to(HashSet)
        yield assertEquals(obtained, expected)

  }

  given (Event => IO[Unit]) = EventBus.noopPublish
  test("when primary is healthy") {
    val remote = Fallback(primary = RemoteMock(1, healthy = true), secondary = RemoteMock(2, healthy = true))
    remote(someRequest).value.flatMap(assertResponse(_, R(1)))
  }

  test("fallback on secondary when primary is not healthy") {
    val remote = Fallback(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = true))
    remote(someRequest).value.flatMap(assertResponse(_, R(2)))
  }

  test("error if both primary and secondary are not healthy") {
    val actual =
      Fallback(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = false)).apply(someRequest)
    assertIO(actual.value, None)
  }
}
