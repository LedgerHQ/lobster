package lobster.config

import parser.ParsingFailure

enum Sexpr:
  def show: String = this match
    case SAtom(value)  => value
    case SText(value)  => s""""$value""""
    case SList(values) => values.map(_.show).mkString("(", " ", ")")

  case SAtom(value: String)
  case SText(value: String)
  case SList(values: Seq[Sexpr])

object Sexpr:
  def parse(input: String): Either[parser.ParsingFailure, Sexpr] =
    parser.apply(input)

  def decode[A](input: String)(using decoder: SexprDecoder[A]): Either[parser.ParsingFailure | DecodingFailure, A] =
    parser.apply(input).flatMap(decoder.decode)
