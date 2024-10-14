package lobster.config

class DecoderTest extends munit.FunSuite {

  def decoderTest[A](input: String, expected: A)(using decoder: SexprDecoder[A]): Unit =
    test(input) {
      assertEquals(Sexpr.decode[A](input), Right(expected))
    }

  decoderTest("atom", "atom")
  decoderTest("123456", 123456)
  decoderTest("true", true)
  decoderTest("false", false)
  decoderTest("()", List.empty[Int])
  decoderTest("(1 2 3)", List(1, 2, 3))

  case class Foo(a: Int, b: String)

  decoderTest(
    "(foo 123 \"bar\")",
    Foo(123, "bar")
  )

  enum Bar:
    case Baz(a: Int, b: String)
    case Qux(c: Boolean)

  decoderTest[Bar](
    "(baz 123 \"qux\")",
    Bar.Baz(123, "qux")
  )

  decoderTest(
    "(qux true)",
    Bar.Qux(true)
  )

  decoderTest[Map[String, Int]](
    """(foo 123 bar 456 "baz" 789)""",
    Map("foo" -> 123, "bar" -> 456, "baz" -> 789)
  )
}
