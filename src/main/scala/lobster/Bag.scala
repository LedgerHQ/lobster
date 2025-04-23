package lobster

import cats.Functor
import cats.SemigroupK
import cats.data.NonEmptyList
import cats.data.NonEmptyMap
import cats.kernel.Order
import cats.kernel.Semigroup
import cats.syntax.all.*

case class Bag[A](shape: Shape, values: NonEmptyList[A]):

  def toList: List[A] = values.toList

  def toNel: NonEmptyList[A] = values

  def map[B](f: A => B): Bag[B] = copy(values = values.map(f))

  def groupBy[K](key: A => K)(using Order[K]): NonEmptyMap[K, Bag[A]] =
    values.groupMapReduceNem(key)(Bag.single[A])

  def forall(f: A => Boolean): Boolean = values.forall(f)

object Bag:

  def single[A](a: A): Bag[A] = Bag(Shape.Single, NonEmptyList.one(a))

  object single:
    def unapply[A](bag: Bag[A]): Option[A] =
      Option.when(bag.shape == Shape.Single)(bag.values.head)

  def multiple[A](as: NonEmptyList[A]): Bag[A] = Bag(Shape.Multiple(as.size), as)

  def concat[A](left: Bag[A], right: Bag[A]): Bag[A] =
    val shape = (left.shape, right.shape) match
      case (Shape.Single, Shape.Single)           => Shape.Multiple(2)
      case (Shape.Single, Shape.Multiple(n))      => Shape.Multiple(n + 1)
      case (Shape.Multiple(n), Shape.Single)      => Shape.Multiple(n + 1)
      case (Shape.Multiple(n), Shape.Multiple(m)) => Shape.Multiple(n + m)

    Bag(shape, left.values |+| right.values)

  given Functor[Bag] with
    def map[A, B](fa: Bag[A])(f: A => B): Bag[B] = fa.map(f)

  given [A]: Semigroup[Bag[A]] with
    def combine(x: Bag[A], y: Bag[A]): Bag[A] = concat(x, y)

  given SemigroupK[Bag] with
    def combineK[A](x: Bag[A], y: Bag[A]): Bag[A] = concat(x, y)
