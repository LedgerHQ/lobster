package lobster.streams

import fs2.Fallible
import fs2.Stream

class RechunkObjectsTest extends munit.FunSuite:

  def run(string: List[String]): Either[Throwable, List[String]] =
    Stream
      .emits(string)
      .through(fs2.data.json.tokens[Fallible, String])
      .through(rechunkObjects)
      .chunks
      .flatMap(chunk => Stream.chunk(chunk).through(fs2.data.json.render.compact[Fallible]))
      .compile
      .toList

  def assertChunking(inputs: List[String], expected: List[String]): Unit =
    run(inputs) match
      case Left(err)  => fail(s"Unexpected error: $err")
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

  // Edge cases and additional scenarios
  test("empty input") {
    val inputs   = List()
    val expected = List()
    assertChunking(inputs, expected)
  }

  test("empty string input") {
    val inputs   = List("")
    val expected = List()
    assertChunking(inputs, expected)
  }

  test("nested objects in single chunk") {
    val inputs   = List("""{"outer": {"inner": "value"}}""")
    val expected = List("""{"outer": {"inner": "value"}}""")
    assertChunking(inputs, expected)
  }

  test("nested objects split across chunks") {
    val inputs   = List("""{"outer": {"inn""", """er": "value"}}""")
    val expected = List("""{"outer": {"inner": "value"}}""")
    assertChunking(inputs, expected)
  }

  test("multiple nested objects") {
    val inputs   = List("""{"a": {"b": 1}}{"c": {"d": 2}}""")
    val expected = List("""{"a": {"b": 1}}{"c": {"d": 2}}""")
    assertChunking(inputs, expected)
  }

  test("three objects across multiple chunks") {
    val inputs   = List("""{"a": 1}{"b":""", """ 2}{"c": 3}""")
    val expected = List("""{"a": 1}""", """{"b": 2}{"c": 3}""")
    assertChunking(inputs, expected)
  }

  test("object split at opening brace") {
    val inputs   = List("""{""", """"key": "value"}""")
    val expected = List("""{"key": "value"}""")
    assertChunking(inputs, expected)
  }

  test("object split at closing brace") {
    val inputs   = List("""{"key": "value"""", """}""")
    val expected = List("""{"key": "value"}""")
    assertChunking(inputs, expected)
  }

  test("multiple objects split at various points") {
    val inputs   = List("""{""", """"a": 1}{"b": 2""", """}{"c": 3}""")
    val expected = List("""{"a": 1}{"b": 2}{"c": 3}""")
    assertChunking(inputs, expected)
  }

  test("deeply nested objects") {
    val inputs   = List("""{"a": {"b": {"c": {"d": "deep"}}}}""")
    val expected = List("""{"a": {"b": {"c": {"d": "deep"}}}}""")
    assertChunking(inputs, expected)
  }

  test("deeply nested objects split across chunks") {
    val inputs   = List("""{"a": {"b": {"c":""", """ {"d": "deep"}}}}""")
    val expected = List("""{"a": {"b": {"c": {"d": "deep"}}}}""")
    assertChunking(inputs, expected)
  }

  test("single character chunks building objects") {
    val inputs   = List("{", "\"", "k", "e", "y", "\"", ":", "\"", "v", "a", "l", "\"", "}")
    val expected = List("""{"key":"val"}""")
    assertChunking(inputs, expected)
  }

  test("object with empty object value") {
    val inputs   = List("""{"nested": {}}""")
    val expected = List("""{"nested": {}}""")
    assertChunking(inputs, expected)
  }
