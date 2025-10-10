package lobster

import fs2.Fallible
import fs2.Stream

class RechunkObjectsTest extends munit.FunSuite:

  def run(string: List[String]): Either[Throwable, List[String]] =
    Stream
      .emits(string)
      .through(fs2.data.json.tokens[Fallible, String])
      .through(streams.rechunkObjects)
      .chunks
      .flatMap(chunk => Stream.chunk(chunk).through(fs2.data.json.render.compact[Fallible]))
      .compile
      .toList

  def assertChunking(inputs: List[String], expected: List[String]): Unit =
    run(inputs) match
      case Left(err) => fail(s"Unexpected error: $err")
      case Right(res) =>
        assertEquals(res, expected.map(_.filterNot(_.isWhitespace)))

  test("single object in one chunk") {
    val inputs   = List("""{"foo": "bar"}""")
    val expected = List("""{"foo": "bar"}""")
    assertChunking(inputs, expected)
  }

  test("multiple objects in one chunk") {
    val inputs   = List("""{"foo": "bar"}{"baz": "qux"}""")
    val expected = List("""{"foo": "bar"}{"baz": "qux"}""")
    assertChunking(inputs, expected)
  }

  test("single object in multiple chunks") {
    val inputs   = List("""{"foo": """, """"bar"}""")
    val expected = List("""{"foo": "bar"}""")
    assertChunking(inputs, expected)
  }

  test("multiple objects in multiple chunks") {
    val inputs   = List("""{"foo": "bar"}{""", """"baz": "qux"}""")
    val expected = List("""{"foo": "bar"}""", """{"baz": "qux"}""")
    assertChunking(inputs, expected)
  }
