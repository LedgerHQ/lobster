package lobster

import cats.effect.IO
import lobster.Fixtures.someRequest

class MapResponseTest extends munit.CatsEffectSuite {
  val expected = HttpResponse(555, List.empty)
  val remote = new Remote:
    override def apply(req: HttpRequest) = IO(Response.ok(List.empty))

  test("the output response can be transformed") {
    val mappedRemote = MapResponse(remote, _ => expected)
    assertIO(mappedRemote(someRequest), expected)
  }
}
