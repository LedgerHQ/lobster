package lobster.events

import cats.effect.*
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import lobster.*
import lobster.scripting.*
import munit.CatsEffectSuite

class TracerTest extends CatsEffectSuite {

  test("trace requests and responses") {
    val response = Response.ok(JrpcResponse(1, None, None).pure)
    val inner = new Remote:
      override def apply(req: HttpRequest) = response.pure[IO]
    (for {
      bus <- EventBus.apply.toResource
      traced    = inner.trace(using bus.publish)
      request   = HttpRequest("http://localhost", JrpcRequest(1, "method", Json.Null).pure, Map.empty)
      publisher = Stream.eval(traced(request))
      subscriber <- bus.subscribe
      events     <- subscriber.concurrently(publisher).take(2).compile.toList.toResource
    } yield {
      val uuid = events.head.asInstanceOf[Tracer.IdentifiedRequest].id
      assertEquals(events, List(Tracer.IdentifiedRequest(uuid, request), Tracer.IdentifiedResponse(uuid, response)))
    }).use_
  }
}
