package lobster.events
import cats.effect.IO

import scala.concurrent.duration.*
import fs2.Stream
import fs2.concurrent.Topic
import cats.syntax.all.*

class Test extends munit.CatsEffectSuite {


  test("can publish and subscribe") {
    (for
        created <- create
        (publish, subscribe) = created
        event = new Event {}
        // it's very important to start your subscription before publishing
        result <- subscribe.concurrently(Stream.eval(publish(event)).drain).take(1).compile.last.toResource
    yield assertEquals(result, Some(event))).use_
  }

  test("can subscribe multiple times") {
    case class Log(val s: String) extends Event
    (for
      b <- Builder.apply.toResource
      subscriber1 <- b.subscribe
      subscriber2 <- b.subscribe
      event1 = Log("event1")
      event2 = Log("event2")
      publish = Stream.evalSeq(List(b.publish(event1), b.publish(event2)).sequence)
      result <- (subscriber1 ++ subscriber2).concurrently(publish.drain).take(4).compile.toList.toResource
    yield assertEquals(result, List(event1, event2))).use_
  }



}
