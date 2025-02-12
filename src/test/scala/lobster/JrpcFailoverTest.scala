package lobster

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.Fixtures.*
import lobster.JrpcFailoverTest.ErrorRemoteMock
import lobster.JrpcFailoverTest.HttpR
import lobster.JrpcFailoverTest.HttpRemoteMock
import lobster.JrpcFailoverTest.SemiErrorRemoteMock
import lobster.events.Event
import lobster.events.EventBus

class JrpcFailoverTest extends munit.CatsEffectSuite {
  given (Event => IO[Unit]) = EventBus.noopPublish

  test("when primary is healthy") {
    val actual =
      JrpcFailover(primary = RemoteMock(1, healthy = true), secondary = RemoteMock(2, healthy = true))
        .apply(someRequest)
    assertIO(actual, R(1))
  }

  test("fallback on secondary when primary is not healthy") {
    val actual =
      JrpcFailover(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = true))
        .apply(someRequest)
    assertIO(actual, R(2))
  }

  test("error if both primary and secondary are not healthy") {
    val actual =
      JrpcFailover(primary = RemoteMock(1, healthy = false), secondary = RemoteMock(2, healthy = false))
        .apply(someRequest)
    assertIO(actual, Error.NoRemoteAvailable)
  }

  test("when primary is healthy but response is in error") {
    val actual =
      JrpcFailover(primary = ErrorRemoteMock(1, healthy = true), secondary = HttpRemoteMock(2, healthy = true))
        .apply(someRequest)
    assertIO(actual, HttpR(someJrpcRequest.id, 2))
  }

  test("batched requests when primary is healthy but some responses are in error") {
    val actual =
      JrpcFailover(primary = SemiErrorRemoteMock(1, healthy = true), secondary = HttpRemoteMock(2, healthy = true))
        .apply(
          someRequest.copy(body =
            List(
              JrpcRequest(1, "method1", Json.Null),
              JrpcRequest(2, "method2", Json.Null),
              JrpcRequest(3, "method1", Json.Null),
              JrpcRequest(4, "method2", Json.Null)
            )
          )
        )
    assertIO(
      actual,
      HttpResponse(
        200,
        List(
          JrpcResponse(1, Some(1.asJson), None),
          JrpcResponse(2, Some(2.asJson), None),
          JrpcResponse(3, Some(1.asJson), None),
          JrpcResponse(4, Some(2.asJson), None)
        )
      )
    )
  }

  test("batched requests when primary is healthy but some responses are in error and secondary not healthy") {
    val actual =
      JrpcFailover(primary = SemiErrorRemoteMock(1, healthy = true), secondary = HttpRemoteMock(2, healthy = false))
        .apply(
          someRequest.copy(body =
            List(
              JrpcRequest(1, "method1", Json.Null),
              JrpcRequest(2, "method2", Json.Null),
              JrpcRequest(3, "method1", Json.Null),
              JrpcRequest(4, "method2", Json.Null)
            )
          )
        )
    assertIO(
      actual,
      HttpResponse(
        200,
        List(
          JrpcResponse(1, Some(1.asJson), None),
          JrpcResponse(2, Some(1.asJson), Some(Json.Null)),
          JrpcResponse(3, Some(1.asJson), None),
          JrpcResponse(4, Some(1.asJson), Some(Json.Null))
        )
      )
    )
  }

}

object JrpcFailoverTest:
  def HttpR(id: Int, i: Int): HttpResponse = HttpResponse(200, JrpcResponse(id, Some(i.asJson), None).pure[List])
  case class HttpRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] =
      IO.pure(HttpResponse(200, req.body.map(r => JrpcResponse(r.id, Some(i.asJson), None))))
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class ErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] =
      IO.pure(HttpResponse(200, JrpcResponse(i, None, Some(Json.Null)).pure[List]))
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class SemiErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): IO[HttpResponse] = IO.pure(
      HttpResponse(200, req.body.map(r => JrpcResponse(r.id, Some(i.asJson), Option.when(r.id % 2 == 0)(Json.Null))))
    )
    override def healthCheck: IO[Boolean] = IO.pure(healthy)
