package lobster.remotes

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.*
import lobster.events.Event
import lobster.events.EventBus
import lobster.remotes.JrpcFailoverTest.*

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
  def HttpR(id: Id, i: Int): HttpResponse = HttpResponse(200, JrpcResponse(id, Some(i.asJson), None).pure[List])

  case class ErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] =
      IO.pure(HttpResponse(200, JrpcResponse(i, None, Some(Json.Null)).pure[List]))
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class SemiErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] = IO.pure(
      HttpResponse(
        200,
        req.body.customMap(r =>
          JrpcResponse(
            r.id,
            Some(i.asJson),
            r.id match
              case identifier: Int if identifier % 2 == 0 => Some(Json.Null)
              case _ => None
          )
        )
      )
    )
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class EmptyResultErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] = IO.pure(
      HttpResponse(
        200,
        req.body.customMap(r =>
          JrpcResponse(
            r.id,
            r.id match
              case identifier: Int if identifier % 2 == 1 => Some(s"remote $i".asJson)
              case _ => None
            ,
            Some(i.asJson)
          )
        )
      )
    )

    override def healthCheck: IO[Boolean] = IO.pure(healthy)
