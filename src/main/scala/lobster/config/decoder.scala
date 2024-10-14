package lobster.config

import lobster.config
import magnolia1.*
import magnolia1.SealedTrait.Subtype
import scala.annotation.tailrec

enum DecodingFailure:
  case Simple(message: String)
  case Batch(errors: Seq[DecodingFailure])

trait SexprDecoder[A]:
  def decode(sexpr: Sexpr): Either[DecodingFailure, A]

object SexprDecoder extends AutoDerivation[SexprDecoder]:

  given SexprDecoder[String] with
    def decode(sexpr: Sexpr): Either[DecodingFailure, String] = sexpr match
      case Sexpr.SAtom(value) => Right(value)
      case Sexpr.SText(value) => Right(value)
      case _                  => Left(DecodingFailure.Simple("Expected atom or text"))

  given SexprDecoder[Int] with
    def decode(sexpr: Sexpr): Either[DecodingFailure, Int] = sexpr match
      case Sexpr.SAtom(value) => value.toIntOption.toRight(DecodingFailure.Simple("Expected integer"))
      case _                  => Left(DecodingFailure.Simple("Expected atom"))

  given SexprDecoder[Boolean] with
    def decode(sexpr: Sexpr): Either[DecodingFailure, Boolean] = sexpr match
      case Sexpr.SAtom("true")  => Right(true)
      case Sexpr.SAtom("false") => Right(false)
      case _                    => Left(DecodingFailure.Simple("Expected atom"))

  given [A](using decoder: SexprDecoder[A]): SexprDecoder[List[A]] with
    def decode(sexpr: Sexpr): Either[DecodingFailure, List[A]] = sexpr match
      case Sexpr.SList(values) =>
        val (errors, successes) = values.partitionMap(decoder.decode)
        if errors.nonEmpty then Left(DecodingFailure.Batch(errors))
        else Right(successes.toList)
      case _ => Left(DecodingFailure.Simple("Expected list"))

  given [K, V](using kdecoder: SexprDecoder[K], vdecoder: SexprDecoder[V]): SexprDecoder[Map[K, V]] with
    def decode(sexpr: Sexpr): Either[DecodingFailure, Map[K, V]] = sexpr match
      // ("key1" value1 "key2" value2)
      case config.Sexpr.SList(values) =>
        val (errors, successes) = values
          .grouped(2)
          .collect { case Seq(key, value) =>
            for
              k <- kdecoder.decode(key)
              v <- vdecoder.decode(value)
            yield k -> v
          }
          .toSeq
          .partitionMap(identity)
        if errors.nonEmpty then Left(DecodingFailure.Batch(errors))
        else Right(successes.toMap)
      case _ => Left(DecodingFailure.Simple("Expected list"))

  def join[T](ctx: CaseClass[SexprDecoder, T]): SexprDecoder[T] =
    val prefix = ctx.typeInfo.short.toLowerCase()
    {
      case Sexpr.SList(Sexpr.SAtom(name) :: tail) =>
        if name.toLowerCase() == prefix then
          ctx
            .constructEither { param => param.typeclass.decode(tail.apply(param.index)) }
            .left
            .map(DecodingFailure.Batch(_))
        else Left(DecodingFailure.Simple(s"Expected $prefix, got $name"))
      case Sexpr.SList(_) => Left(DecodingFailure.Simple("Expected non-empty list"))
      case expr           => Left(DecodingFailure.Simple(s"Expected list, got $expr"))
    }

  def split[T](ctx: SealedTrait[SexprDecoder, T]): SexprDecoder[T] = expr =>
    @tailrec
    def loop(subtypes: List[Subtype[SexprDecoder, T, ?]]): Either[DecodingFailure, T] = subtypes match
      case Nil =>
        Left(DecodingFailure.Simple(s"Expr ${expr.show} doesn't match any subtype ${ctx.subtypes.mkString(", ")}"))
      case subtype :: tail =>
        subtype.typeclass.decode(expr).map(subtype.cast) match
          case Left(value)  => loop(tail)
          case Right(value) => Right(value)

    loop(ctx.subtypes.toList)
