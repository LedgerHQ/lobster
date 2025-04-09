package lobster.events

import cats.data.OptionT
import cats.effect.*
import fs2.Stream
import lobster.*
import munit.CatsEffectSuite

class TracerTest extends CatsEffectSuite {

  test("trace requests and responses") {
    val response = HttpResponse(200, Bag.Single(JrpcResponse(RequestID.Num(1), None, None)))
    val inner = new Remote:
      override def apply(req: HttpRequest) = OptionT.pure(response)
      override def healthCheck             = IO.pure(true)
    (for {
      bus <- EventBus.apply.toResource
      traced    = Tracer(inner)(using bus.publish)
      request   = HttpRequest("http://localhost", Bag.Single(JrpcRequest(RequestID.Num(1), "method", None)), Map.empty)
      publisher = Stream.eval(traced(request).value).drain
      subscriber <- bus.subscribe
      events     <- subscriber.concurrently(publisher).take(2).compile.toList.toResource
    } yield {
      val uuid = events.head.asInstanceOf[Tracer.IdentifiedRequest].id
      assertEquals(events, List(Tracer.IdentifiedRequest(uuid, request), Tracer.IdentifiedResponse(uuid, response)))
    }).use_
  }
}
