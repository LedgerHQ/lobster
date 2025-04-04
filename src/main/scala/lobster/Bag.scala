package lobster

import cats.Functor
import cats.Reducible
import cats.data.NonEmptyList
import cats.data.NonEmptyMap
import cats.kernel.Order

enum Bag[A]:
  case Single(a: A)
  case Multiple(as: NonEmptyList[A])

  def toList: List[A] = this match
    case Single(a)    => a :: Nil
    case Multiple(as) => as.toList

  def map[B](f: A => B): Bag[B] = this match
    case Single(a)    => Single(f(a))
    case Multiple(as) => Multiple(as.map(f))

  def distinct(using Order[A]): Bag[A] = this match
    case Single(a)    => Single(a)
    case Multiple(as) => Multiple(as.distinct)

  def groupBy[K](using Order[K])(key: A => K): NonEmptyMap[K, Bag[A]] = this match
    case bag: Single[A]   => NonEmptyMap.one(key(bag.a), bag)
    case bag: Multiple[A] => bag.as.groupByNem(key).map(Bag.Multiple.apply)

  def attemptSingle: Bag[A] =
    this match
      case Multiple(as) => if as.tail.isEmpty then Single(as.head) else this
      case bag          => bag

  def attemptMultiple: Bag[A] =
    this match
      case Single(a) => Multiple(NonEmptyList.one(a))
      case bag       => bag

object Bag:
  def one[A](a: A): Bag.Single[A] = Single(a)

  def multiple[A](a: A, as: A*): Bag.Multiple[A] = Multiple(NonEmptyList.of(a, as*))

  def unsafeMultiple[A](as: List[A]): Bag.Multiple[A] =
    require(as.nonEmpty, "Bag cannot be empty")
    Multiple(NonEmptyList.fromListUnsafe(as))

  def concat[A, M[_]: Reducible](bags: M[Bag.Multiple[A]]): Bag.Multiple[A] =
    Bag.Multiple(Reducible[M].reduceMap(bags)(_.as))

  given Functor[Bag] with
    def map[A, B](fa: Bag[A])(f: A => B): Bag[B] = fa.map(f)
