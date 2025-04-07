package lobster

import cats.Functor
import cats.SemigroupK
import cats.Traverse
import cats.data.Ior
import cats.data.Ior.Both
import cats.data.NonEmptyList
import cats.data.NonEmptyMap
import cats.kernel.Order
import cats.kernel.Semigroup

enum Bag[A]:
  case Single(a: A)
  case Multiple(as: NonEmptyList[A])

  def toList: List[A] = this match
    case Single(a)    => a :: Nil
    case Multiple(as) => as.toList

  def toNel: NonEmptyList[A] = this match
    case Single(a)    => NonEmptyList.one(a)
    case Multiple(as) => as

  def map[B](f: A => B): Bag[B] = this match
    case Single(a)    => Single(f(a))
    case Multiple(as) => Multiple(as.map(f))

  def distinct(using Order[A]): Bag[A] = this match
    case Single(a)    => Single(a)
    case Multiple(as) => Multiple(as.distinct)

  def groupBy[K](key: A => K)(using Order[K]): NonEmptyMap[K, Bag[A]] =
    toNel.groupMapReduceNem(key)(Single.apply)

  def partition(f: A => Boolean): Ior[Bag[A], Bag[A]] = this match
    case bag: Single[A] => if f(bag.a) then Ior.Right(bag) else Ior.Left(bag)

    case Multiple(as) =>
      val init =
        if f(as.head)
        then Ior.Right(NonEmptyList.one(as.head))
        else Ior.Left(NonEmptyList.one(as.head))

      as.tail.foldRight(init) {
        case (elem, Ior.Right(as)) if f(elem)         => Ior.Right(elem :: as)
        case (elem, Ior.Right(as))                    => Ior.Both(NonEmptyList.one(elem), as)
        case (elem, Ior.Left(as)) if f(elem)          => Ior.Both(as, NonEmptyList.one(elem))
        case (elem, Ior.Left(as))                     => Ior.Left(elem :: as)
        case (elem, Ior.Both(left, right)) if f(elem) => Ior.Both(left, elem :: right)
        case (elem, Ior.Both(left, right))            => Ior.Both(elem :: left, right)
      } match
        case Ior.Left(a)    => Ior.Left(Bag.Multiple(a))
        case Ior.Right(b)   => Ior.Right(Bag.Multiple(b))
        case Ior.Both(a, b) => Both(Bag.Multiple(a), Bag.Multiple(b))

  def shape: Bag.Shape =
    this match
      case bag: Single[A]   => Bag.Shape.Single
      case bag: Multiple[A] => Bag.Shape.Multiple(bag.as.size)

  def attemptReshape(shape: Bag.Shape): Option[Bag[A]] =
    shape match
      case Bag.Shape.Single =>
        this match
          case bag: Single[A] => Some(bag)
          case Multiple(as)   => Option.when(as.size == 1)(Single(as.head))

      case Bag.Shape.Multiple(n) =>
        this match
          case bag: Single[A]   => Option.when(n == 1)(Multiple(NonEmptyList.of(bag.a)))
          case bag: Multiple[A] => Option.when(bag.as.size == n)(bag)

object Bag:

  enum Shape:
    case Single
    case Multiple(n: Int)

  def concat[A](left: Bag[A], right: Bag[A]): Bag[A] =
    (left, right) match
      case (Single(a), Single(b))     => Multiple(NonEmptyList.of(a, b))
      case (Single(a), Multiple(b))   => Multiple(b.prepend(a))
      case (Multiple(a), Single(b))   => Multiple(a.append(b))
      case (Multiple(a), Multiple(b)) => Multiple(a.concatNel(b))

  given Functor[Bag] with
    def map[A, B](fa: Bag[A])(f: A => B): Bag[B] = fa.map(f)

  given [A]: Semigroup[Bag[A]] with
    def combine(x: Bag[A], y: Bag[A]): Bag[A] = concat(x, y)

  given SemigroupK[Bag] with
    def combineK[A](x: Bag[A], y: Bag[A]): Bag[A] = concat(x, y)
