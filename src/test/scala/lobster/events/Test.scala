package lobster.events
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Stream

class Test extends munit.CatsEffectSuite {

  test("can publish and subscribe") {
    (for
      created <- create
      (publish, subscribe) = created
      event                = new Event {}
      // it's very important to start your subscription before publishing
      result <- subscribe.concurrently(Stream.eval(publish(event))).take(1).compile.last.toResource
    yield assertEquals(result, Some(event))).use_
  }

  test("can subscribe multiple times") {
    case class Log(val s: String) extends Event
    (for
      b           <- EventBus.apply.toResource
      subscriber1 <- b.subscribe
      subscriber2 <- b.subscribe
      e1          = Log("event1")
      e2          = Log("event2")
      publish     = Stream.evalSeq(List(b.publish(e1), b.publish(e2)).sequence)
      subscribers = subscriber1.take(2) ++ subscriber2.take(2)
      result <- subscribers.concurrently(publish).take(4).compile.toList.toResource
    yield assertEquals(result, List(e1, e2, e1, e2))).use_
  }

}
