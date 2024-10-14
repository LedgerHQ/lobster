package lobster.config

class ParserTest extends munit.FunSuite {

  def parserTest(input: String, expected: Sexpr): Unit =
    test(input) {
      assertEquals(Sexpr.parse(input), Right(expected))
    }

  parserTest("atom", Sexpr.SAtom("atom"))
  parserTest("atom-with-kebab-case", Sexpr.SAtom("atom-with-kebab-case"))
  parserTest("123456", Sexpr.SAtom("123456"))
  parserTest("\"text with space\"", Sexpr.SText("text with space"))
  parserTest("\"\"", Sexpr.SText(""))
  parserTest("\"http://localhost:4545\"", Sexpr.SText("http://localhost:4545"))
  parserTest("()", Sexpr.SList(Seq.empty))
  parserTest("(a)", Sexpr.SList(Seq(Sexpr.SAtom("a"))))
  parserTest("(a b)", Sexpr.SList(Seq(Sexpr.SAtom("a"), Sexpr.SAtom("b"))))
  parserTest(
    "(a (b (c d)))",
    Sexpr.SList(
      Seq(
        Sexpr.SAtom("a"),
        Sexpr.SList(
          Seq(
            Sexpr.SAtom("b"),
            Sexpr.SList(
              Seq(
                Sexpr.SAtom("c"),
                Sexpr.SAtom("d")
              )
            )
          )
        )
      )
    )
  )

}
