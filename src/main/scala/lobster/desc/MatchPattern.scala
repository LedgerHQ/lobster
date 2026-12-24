// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.util.Try

/**
 * Pattern language of cache policies, the same as eRPC's: `|` (or), `&` (and), `!` (not), parentheses, and `*`
 * for any text. `<empty>` matches the empty string. `>`, `>=`, `<`, `<=` and `=` compare `0x` numbers.
 */
enum MatchPattern:
  case Or(left: MatchPattern, right: MatchPattern)
  case And(left: MatchPattern, right: MatchPattern)
  case Not(operand: MatchPattern)
  case Empty
  case Compare(op: MatchPattern.Comparison, number: Long)
  case Glob(parts: List[String])

  def matches(value: String): Boolean = this match
    case Or(left, right)     => left.matches(value) || right.matches(value)
    case And(left, right)    => left.matches(value) && right.matches(value)
    case Not(operand)        => !operand.matches(value)
    case Empty               => value.isEmpty
    case Compare(op, number) => value.startsWith("0x") && MatchPattern.parseNumber(value).exists(op.test(_, number))
    case Glob(parts)         => MatchPattern.globMatches(parts, value)

object MatchPattern:

  enum Comparison(val symbol: String, val test: (Long, Long) => Boolean):
    case AtLeast extends Comparison(">=", _ >= _)
    case AtMost  extends Comparison("<=", _ <= _)
    case Above   extends Comparison(">", _ > _)
    case Below   extends Comparison("<", _ < _)
    case Equal   extends Comparison("=", _ == _)

  val Any: MatchPattern = Glob(List("", ""))

  def parse(input: String): Either[String, MatchPattern] =
    parseOr(tokenize(input))
      .flatMap {
        case (pattern, Nil)       => Right(pattern)
        case (_, unexpected :: _) => Left(s"unexpected '$unexpected'")
      }
      .left
      .map(reason => s"Invalid pattern '$input': $reason")

  private type Parsed = Either[String, (MatchPattern, List[String])]

  private val token     = raw"[|&!()]|[^|&!()\s]+".r
  private val operators = Set("|", "&", "!", "(", ")")

  private def tokenize(input: String): List[String] = token.findAllIn(input).toList

  private def parseOr(tokens: List[String]): Parsed  = parseChain("|", Or(_, _), parseAnd)(tokens)
  private def parseAnd(tokens: List[String]): Parsed = parseChain("&", And(_, _), parseUnary)(tokens)

  private def parseChain(
      operator: String,
      combine: (MatchPattern, MatchPattern) => MatchPattern,
      operand: List[String] => Parsed
  )(tokens: List[String]): Parsed =
    def rest(left: MatchPattern, remaining: List[String]): Parsed = remaining match
      case `operator` :: tail => operand(tail).flatMap((right, next) => rest(combine(left, right), next))
      case _                  => Right(left -> remaining)
    operand(tokens).flatMap(rest)

  private def parseUnary(tokens: List[String]): Parsed = tokens match
    case "!" :: tail => parseUnary(tail).map((operand, rest) => Not(operand) -> rest)
    case "(" :: tail =>
      parseOr(tail).flatMap {
        case (inner, ")" :: rest) => Right(inner -> rest)
        case _                    => Left("missing ')'")
      }
    case text :: rest if !operators(text) => parseLeaf(text).map(_ -> rest)
    case text :: _                        => Left(s"unexpected '$text'")
    case Nil                              => Left("unexpected end")

  private def parseLeaf(text: String): Either[String, MatchPattern] =
    if text == "<empty>" then Right(Empty)
    else
      Comparison.values.find(op => text.startsWith(op.symbol)) match
        case Some(op) =>
          val number = text.stripPrefix(op.symbol)
          parseNumber(number).map(Compare(op, _)).toRight(s"'$number' is not a number")
        case None => Right(Glob(text.split("\\*", -1).toList))

  private def parseNumber(text: String): Option[Long] =
    if text.startsWith("0x") then Try(java.lang.Long.parseLong(text.drop(2), 16)).toOption
    else text.toLongOption

  // `parts` is the pattern cut at each `*`: the first is a prefix, the last a suffix, the others appear in order.
  private def globMatches(parts: List[String], value: String): Boolean = parts match
    case Nil            => value.isEmpty
    case exact :: Nil   => value == exact
    case prefix :: rest =>
      val suffix = rest.last
      val end    = value.length - suffix.length
      value.startsWith(prefix) && value.endsWith(suffix) && end >= prefix.length &&
      rest.init
        .foldLeft(Option(prefix.length)) { (from, part) =>
          from.map(value.indexOf(part, _)).filter(at => at >= 0 && at + part.length <= end).map(_ + part.length)
        }
        .isDefined
