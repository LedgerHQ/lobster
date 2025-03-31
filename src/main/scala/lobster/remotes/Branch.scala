package lobster.remotes

import cats.data.Writer
import cats.effect.IO
import cats.kernel.Semigroup
import cats.syntax.all.*
import lobster.*
import lobster.events.*
import lobster.remotes.Branch.*
import scala.annotation.targetName

class Branch(pred: Predicate, yes: Remote, no: Remote)(using publish: Event => IO[Unit]) extends Remote:
  override def apply(req: HttpRequest): IO[Response] =
    val writer: Writer[List[Event], Boolean] = pred(req)
    val publishEvents =
      val events: List[Event] = writer.written
      events.traverse(publish).void
    val remote = if writer.value then yes else no
    publishEvents *> remote(req)

object Branch {

  type Predicate = HttpRequest => Writer[List[Event], Boolean]

  object Predicate {

    def orCombine(p1: Predicate, p2: Predicate): Predicate =
      req =>
        val w1 = p1(req)
        if w1.value then w1 else w1.flatMap(_ => p2(req))

    def andCombine(p1: Predicate, p2: Predicate): Predicate =
      req =>
        val w1 = p1(req)
        if w1.value then w1.flatMap(_ => p2(req)) else w1

    def any(predicates: Predicate*) =
      predicates.foldLeft[Predicate](_ => Writer.value(false))(orCombine)

    def all(predicates: Predicate*) =
      predicates.foldLeft[Predicate](_ => Writer.value(true))(andCombine)

    def queryParam(param: (String, String)): Predicate =
      val (key, value) = param
      queryParam(key, _ == value)

    def queryParam(key: String, predicate: String => Boolean): Predicate =
      req => Writer.value(req.queryParams.get(key).exists(predicate))

    def method(method: Method): Predicate =
      req =>
        val methods            = req.body.customMapList(_.method).distinct
        val homogeneousMethods = methods.forall(_ == method)
        methods match
          case Nil                     => Writer(List(MethodSwitch(Nil)), false)
          case _ if homogeneousMethods => Writer(MethodSwitch(methods).pure, true)
          case _                       => Writer.value(false)
  }

  extension (p1: Predicate)
    @targetName("orPredicateOperator")
    def ||(p2: Predicate): Predicate = Predicate.orCombine(p1, p2)
    @targetName("andPredicateOperator")
    def &&(p2: Predicate): Predicate = Predicate.andCombine(p1, p2)

  case class MethodSwitch(methods: List[Method]) extends Event

}
