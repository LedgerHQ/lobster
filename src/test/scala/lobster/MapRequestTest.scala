package lobster

import cats.effect.IO
import lobster.Fixtures.someRequest
import lobster.scripting.*

class MapRequestTest extends munit.CatsEffectSuite {

  val remote = new Remote:
    override def apply(req: HttpRequest) =
      IO {
        assertEquals(req.uri, "http://modified")
        expected
      }
  val expected                               = Response.ok(List.empty)
  def mapping(req: HttpRequest): HttpRequest = req.copy(uri = "http://modified")

  test("the input request can be transformed") {
    val mappedRemote = MapRequest(remote, _.copy(uri = "http://modified"))
    assertIO(mappedRemote(someRequest), expected)
  }

  test("alternative syntax can be used to chain") {
    val mappedRemote = remote.contramap(mapping)
    assertIO(mappedRemote(someRequest), expected)
  }
}
