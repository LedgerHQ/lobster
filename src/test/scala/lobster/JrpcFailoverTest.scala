package lobster

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.Fixtures.*
import lobster.JrpcFailoverTest.*
import lobster.events.Event
import lobster.events.EventBus

class JrpcFailoverTest extends munit.CatsEffectSuite {
  given (Event => IO[Unit]) = EventBus.noopPublish

  test("when primary is healthy but response is in error") {
    val actual =
      JrpcFailover(
        primary = ErrorRemoteMock(1, healthy = true),
        secondary = HttpRemoteMock(2, healthy = true),
        _.error.isDefined
      )
        .apply(someRequest)
    assertIO(actual, HttpR(someJrpcRequest.id, 2))
  }

  test("batched requests when primary is healthy but some responses are in error") {
    val actual =
      JrpcFailover(
        primary = SemiErrorRemoteMock(1, healthy = true),
        secondary = HttpRemoteMock(2, healthy = true),
        _.error.isDefined
      )
        .apply(
          someRequest.copy(body =
            List(
              mkJrpcRequest("method1", id = 1),
              mkJrpcRequest("method2", id = 2),
              mkJrpcRequest("method1", id = 3),
              mkJrpcRequest("method2", id = 4)
            )
          )
        )
    assertIO(
      actual,
      HttpResponse(
        200,
        List(
          mkJrpcResponse(1, 1),
          mkJrpcResponse(2, 2),
          mkJrpcResponse(3, 1),
          mkJrpcResponse(4, 2)
        )
      )
    )
  }

  test("batched requests when primary is healthy but some responses are in error 2") {
    val actual =
      JrpcFailover(
        primary = EmptyResultErrorRemoteMock(1, healthy = true),
        secondary = HttpRemoteMock(2, healthy = true),
        _.result.isEmpty
      )
        .apply(
          someRequest.copy(body =
            List(
              mkJrpcRequest("method1", id = 1),
              mkJrpcRequest("method1", id = 2),
              mkJrpcRequest("method2", id = 3),
              mkJrpcRequest("method2", id = 4)
            )
          )
        )
    assertIO(
      actual,
      HttpResponse(
        200,
        List(
          JrpcResponse(1, Some("remote 1".asJson), Some(1.asJson)),
          JrpcResponse(2, Some(2.asJson), None),
          JrpcResponse(3, Some("remote 1".asJson), Some(1.asJson)),
          JrpcResponse(4, Some(2.asJson), None)
        )
      )
    )
  }

}

object JrpcFailoverTest:
  def HttpR(id: Int, i: Int): HttpResponse = HttpResponse(200, JrpcResponse(id, Some(i.asJson), None).pure[List])

  case class ErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] =
      IO.pure(HttpResponse(200, JrpcResponse(i, None, Some(Json.Null)).pure[List]))
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class SemiErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] = IO.pure(
      HttpResponse(
        200,
        req.body.customMap(r => JrpcResponse(r.id, Some(i.asJson), Option.when(r.id % 2 == 0)(Json.Null)))
      )
    )
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class EmptyResultErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] = IO.pure(
      HttpResponse(
        200,
        req.body.customMap(r => JrpcResponse(r.id, Option.when(r.id % 2 == 1)(s"remote $i".asJson), Some(i.asJson)))
      )
    )

    override def healthCheck: IO[Boolean] = IO.pure(healthy)
