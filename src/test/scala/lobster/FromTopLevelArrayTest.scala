package lobster

import cats.effect.IO
import fs2.Stream
import fs2.data.json.Token
import lobster.streams.*

class FromTopLevelArrayTest extends munit.FunSuite {

  // Helper to convert JSON string to tokens
  private def jsonToTokens(json: String): IO[List[Token]] =
    Stream
      .emit(json)
      .through(fs2.data.json.tokens[IO, String])
      .compile
      .toList

  // Helper to run the stripTopLevelArray function from JSON string
  private def runStripArrayFromJson(json: String): IO[List[Token]] =
    jsonToTokens(json).flatMap { tokens =>
      Stream
        .emits(tokens)
        .through(stripTopLevelArray[IO])
        .compile
        .toList
    }

  private def runStripArrayExpectErrorFromJson[E <: Throwable](json: String): IO[E] =
    jsonToTokens(json).flatMap { tokens =>
      Stream
        .emits(tokens)
        .through(stripTopLevelArray[IO])
        .compile
        .toList
        .attempt
        .map(_.swap.getOrElse(throw new RuntimeException("Expected error but got success")).asInstanceOf[E])
    }

  // === HAPPY PATH TESTS ===

  test("simple array with single element") {
    val input        = "[42]"
    val expectedJson = "42"

    for {
      result   <- runStripArrayFromJson(input)
      expected <- jsonToTokens(expectedJson)
    } yield assertEquals(result, expected)
  }

  test("array with multiple elements") {
    val input = "[1, 2, 3]"

    for {
      result    <- runStripArrayFromJson(input)
      expected1 <- jsonToTokens("1")
      expected2 <- jsonToTokens("2")
      expected3 <- jsonToTokens("3")
    } yield assertEquals(result, expected1 ++ expected2 ++ expected3)
  }

  test("array with nested objects") {
    val input = """[{"a": 1}, {"b": 2}]"""

    for {
      result    <- runStripArrayFromJson(input)
      expected1 <- jsonToTokens("""{"a": 1}""")
      expected2 <- jsonToTokens("""{"b": 2}""")
    } yield assertEquals(result, expected1 ++ expected2)
  }

  test("empty array") {
    val input = "[]"

    runStripArrayFromJson(input).map { result =>
      assertEquals(result, List.empty[Token])
    }
  }

  // === NESTED ARRAY TESTS ===

  test("array containing nested arrays") {
    val input = "[[1, 2], [3, 4]]"

    for {
      result    <- runStripArrayFromJson(input)
      expected1 <- jsonToTokens("[1, 2]")
      expected2 <- jsonToTokens("[3, 4]")
    } yield assertEquals(result, expected1 ++ expected2)
  }

  test("deeply nested arrays") {
    val input = "[[[1]], [[2]]]"

    for {
      result    <- runStripArrayFromJson(input)
      expected1 <- jsonToTokens("[[1]]")
      expected2 <- jsonToTokens("[[2]]")
    } yield assertEquals(result, expected1 ++ expected2)
  }

  test("mixed nesting with objects and arrays") {
    val input = """[{"arr": [1, 2]}, [{"key": "value"}]]"""

    for {
      result    <- runStripArrayFromJson(input)
      expected1 <- jsonToTokens("""{"arr": [1, 2]}""")
      expected2 <- jsonToTokens("""[{"key": "value"}]""")
    } yield assertEquals(result, expected1 ++ expected2)
  }

  // === ERROR HANDLING TESTS ===

  test("NotAnArray - starts with object") {
    val input = """{"key": "value"}"""

    runStripArrayExpectErrorFromJson[ExtractArrayError](input).map { error =>
      assertEquals(error, ExtractArrayError.NotAnArray)
    }
  }

  test("NotAnArray - starts with primitive") {
    val input = "42"

    runStripArrayExpectErrorFromJson[ExtractArrayError](input).map { error =>
      assertEquals(error, ExtractArrayError.NotAnArray)
    }
  }

  test("IncompleteArray - missing end bracket") {
    val input = "[1, 2"

    runStripArrayExpectErrorFromJson[ExtractArrayError](input).map { error =>
      assertEquals(error, ExtractArrayError.IncompleteArray)
    }
  }

  test("IncompleteArray - unbalanced nested arrays") {
    val input = "[[1, 2]"

    runStripArrayExpectErrorFromJson[ExtractArrayError](input).map { error =>
      assertEquals(error, ExtractArrayError.IncompleteArray)
    }
  }

  test("EndOfStream - extra tokens after array") {
    // This test needs to be done with manual tokens since JSON parsing would fail
    val input = "[1]42"

    runStripArrayExpectErrorFromJson[ExtractArrayError](input).map { error =>
      assertEquals(error, ExtractArrayError.EndOfStream)
    }
  }

  // === EDGE CASES ===

  test("empty stream") {
    runStripArrayFromJson("").map { result =>
      assertEquals(result, List.empty[Token])
    }
  }

  test("array with null values") {
    val input = "[null, 1, null]"

    for {
      result    <- runStripArrayFromJson(input)
      expected1 <- jsonToTokens("null")
      expected2 <- jsonToTokens("1")
      expected3 <- jsonToTokens("null")
    } yield assertEquals(result, expected1 ++ expected2 ++ expected3)
  }

  test("array with boolean values") {
    val input = "[true, false]"

    for {
      result    <- runStripArrayFromJson(input)
      expected1 <- jsonToTokens("true")
      expected2 <- jsonToTokens("false")
    } yield assertEquals(result, expected1 ++ expected2)
  }

  test("array with string values") {
    val input = """["hello", "world"]"""

    for {
      result    <- runStripArrayFromJson(input)
      expected1 <- jsonToTokens("\"hello\"")
      expected2 <- jsonToTokens("\"world\"")
    } yield assertEquals(result, expected1 ++ expected2)
  }
}
