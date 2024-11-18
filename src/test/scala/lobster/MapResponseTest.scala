package lobster

import cats.effect.IO
import lobster.Fixtures.someRequest
import lobster.scripting.*

class MapResponseTest extends munit.CatsEffectSuite {
  val expected = HttpResponse(555, List.empty)

  test("the output response can be transformed") {
    val expected = HttpResponse(555, List.empty)
    val remote = new Remote:
      override def apply(req: HttpRequest) = IO(Response.ok(List.empty))
    val mappedRemote = MapResponse(remote, _ => expected)
    assertIO(mappedRemote(someRequest), expected)
  }

  test("alternative syntax can be used to chain") {
    val remote = new Remote:
      override def apply(req: HttpRequest) = IO(Response.ok(List.empty))
    val mappedRemote = remote.map(_ => expected)
    assertIO(mappedRemote(someRequest), expected)
  }
}
