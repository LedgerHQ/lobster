package lobster.remotes

import cats.data.NonEmptyList
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.*
import lobster.events.Event
import lobster.events.EventBus
import lobster.remotes.JrpcFailoverTest.*
import scala.collection.immutable.HashSet

class JrpcFailoverTest extends munit.CatsEffectSuite {
  given (Event => IO[Unit]) = EventBus.noopPublish

  def assertResponse(obtained: Option[HttpResponse], expected: Option[HttpResponse]): IO[Unit] = {
    (obtained, expected) match
      case (None, None)           => IO.unit
      case (None, Some(_))        => IO(fail("Expected a response but got None"))
      case (Some(response), None) => IO(fail(s"Expected None but got a response: $response"))
      case (Some(obtained), Some(expected)) =>
        assertEquals(obtained.statusCode, expected.statusCode)
        for
          obtained <- obtained.body.compile.to(HashSet)
          expected <- expected.body.compile.to(HashSet)
        yield assertEquals(obtained, expected)

  }

  test("when primary is healthy but response is in error") {
    val remote =
      JrpcFailover(
        primary = ErrorRemoteMock(1, healthy = true),
        secondary = HttpRemoteMock(2, healthy = true),
        _.error.isDefined
      )
    remote(someRequest).value.flatMap(assertResponse(_, Some(HttpR(someJrpcRequest.id, 2))))
  }

  test("batched requests when primary is healthy but some responses are in error") {
    val remote =
      JrpcFailover(
        primary = SemiErrorRemoteMock(1, healthy = true),
        secondary = HttpRemoteMock(2, healthy = true),
        _.error.isDefined
      )

    val request = someRequest.copy(body =
      Bag.Multiple(
        NonEmptyList.of(
          mkJrpcRequest("method1", id = 1),
          mkJrpcRequest("method2", id = 2),
          mkJrpcRequest("method1", id = 3),
          mkJrpcRequest("method2", id = 4)
        )
      )
    )

    val expected = Some(
      HttpResponse(
        200,
        Stream(
          JrpcResponse(RequestID.Num(1), Some(1.asJson), None),
          JrpcResponse(RequestID.Num(2), Some(2.asJson), None),
          JrpcResponse(RequestID.Num(3), Some(1.asJson), None),
          JrpcResponse(RequestID.Num(4), Some(2.asJson), None)
        )
      )
    )

    remote(request).value.flatMap(assertResponse(_, expected))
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
            Bag.Multiple(
              NonEmptyList.of(
                mkJrpcRequest("method1", id = 1),
                mkJrpcRequest("method1", id = 2),
                mkJrpcRequest("method2", id = 3),
                mkJrpcRequest("method2", id = 4)
              )
            )
          )
        )
    actual.value.flatMap { response =>
      IO.delay {
        assert(response.isDefined)
        assertEquals(response.get.statusCode, 200)
      } *> response.get.body.compile.toList.map { values =>
        assertEquals(
          values.sortBy(_.id.toString()),
          List(
            JrpcResponse(RequestID.Num(1), Some("remote 1".asJson), jrpcError(1.asJson)),
            JrpcResponse(RequestID.Num(2), Some(2.asJson), None),
            JrpcResponse(RequestID.Num(3), Some("remote 1".asJson), jrpcError(1.asJson)),
            JrpcResponse(RequestID.Num(4), Some(2.asJson), None)
          )
        )
      }
    }
  }

}

object JrpcFailoverTest:
  def HttpR(id: RequestID, i: Int): HttpResponse =
    HttpResponse(200, Stream(JrpcResponse(id, Some(i.asJson), None)))

  def jrpcError(data: Json): Option[JrpcError] =
    JrpcError(1, "fake", data.some).some

  case class ErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
      OptionT.pure(HttpResponse(200, Stream(JrpcResponse(RequestID.Num(i), None, jrpcError(Json.Null)))))
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class SemiErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] = OptionT.pure(
      HttpResponse(
        200,
        Stream
          .emits(req.body.toList)
          .map(r =>
            JrpcResponse(
              r.id,
              Some(i.asJson),
              r.id match
                case RequestID.Num(id) if id % 2 == 0 => jrpcError(Json.Null)
                case _ => None
            )
          )
      )
    )
    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class EmptyResultErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] = OptionT.pure(
      HttpResponse(
        200,
        Stream
          .emits(req.body.toList)
          .map(r =>
            JrpcResponse(
              r.id,
              r.id match
                case RequestID.Num(id) if id % 2 == 1 => Some(s"remote $i".asJson)
                case _ => None
              ,
              jrpcError(i.asJson)
            )
          )
      )
    )

    override def healthCheck: IO[Boolean] = IO.pure(healthy)
