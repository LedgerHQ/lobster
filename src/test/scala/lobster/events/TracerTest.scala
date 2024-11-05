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
    val response = HttpResponse.ok(JsonRPCResponse(1, None, None))
    val inner = new Remote:
      override def apply(req: HttpRequest) = response.pure[IO]
    (for {
      bus <- EventBus.apply.toResource
      traced    = inner.trace(using bus.publish)
      request   = HttpRequest("http://localhost", JsonRPCRequest(1, "2.0".some, "method", Json.Null))
      publisher = Stream.eval(traced(request))
      subscriber <- bus.subscribe
      events     <- subscriber.concurrently(publisher).take(2).compile.toList.toResource
    } yield {
      val uuid = events.head.asInstanceOf[Tracer.Request].id
      assertEquals(events, List(Tracer.Request(uuid, request), Tracer.Response(uuid, response)))
    }).use_
  }
}
