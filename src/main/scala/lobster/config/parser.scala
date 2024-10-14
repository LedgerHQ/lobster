package lobster.config.parser

import fastparse.*
import fastparse.ScriptWhitespace.*
import lobster.config.Sexpr
import scala.util.control.NoStackTrace

final case class ParsingFailure(message: String) extends Exception(message), NoStackTrace

def apply(input: String): Either[ParsingFailure, Sexpr] =

  def atom[$: P]: P[Sexpr.SAtom] = P(CharsWhile(c => c.isLetterOrDigit || c == '-').!).map(Sexpr.SAtom(_))

  def text[$: P]: P[Sexpr.SText] = P("\"" ~/ CharsWhile(_ != '"', min = 0).! ~ "\"").map(Sexpr.SText(_))

  def list[$: P]: P[Sexpr.SList] = P("(" ~/ expr.rep ~ ")").map(Sexpr.SList(_))

  def expr[$: P]: P[Sexpr] = P(list | text | atom)

  parse(input, expr(_)) match
    case Parsed.Success(value, _) => Right(value)
    case Parsed.Failure(_, index, extra) =>
      Left(ParsingFailure(s"Failed to parse input at index $index: ${extra.trace}"))
