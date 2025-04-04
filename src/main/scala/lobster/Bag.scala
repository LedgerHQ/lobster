package lobster

import cats.Functor
import cats.data.NonEmptyList

enum Bag[A]:
  case Single(a: A)
  case Multiple(as: NonEmptyList[A])

  def toList: List[A] = this match
    case Single(a)    => a :: Nil
    case Multiple(as) => as.toList

object Bag:
  def one[A](a: A): Bag[A] = Single(a)

  def multiple[A](a: A, as: A*): Bag[A] = Multiple(NonEmptyList.of(a, as*))

  given Functor[Bag] with
    def map[A, B](fa: Bag[A])(f: A => B): Bag[B] = fa match
      case Single(a)    => Single(f(a))
      case Multiple(as) => Multiple(as.map(f))
