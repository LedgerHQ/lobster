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
import lobster.remotes.JrpcFailoverTest.*
import scala.collection.immutable.HashSet

class JrpcFailoverTest extends munit.CatsEffectSuite {

  test("when primary is healthy but response is in error") {
    val remote = RemoteClient(
      JrpcFailover(
        primary = ErrorRemoteMock(1, healthy = true),
        secondary = HttpRemoteMock(2, healthy = true),
        _.error.isDefined
      )
    )

    remote.process(someRequest).flatMap { res =>
      IO(assertEquals(res, Some(CompiledResponse.simpleMockWithID(someJrpcRequest.id, 2))))
    }
  }

  test("batched requests when primary is healthy but some responses are in error") {
    val remote = RemoteClient(
      JrpcFailover(
        primary = SemiErrorRemoteMock(1, healthy = true),
        secondary = HttpRemoteMock(2, healthy = true),
        _.error.isDefined
      )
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
      CompiledResponse(
        200,
        HashSet(
          WireResponse(RequestID.Num(1), Some(1.asJson), None),
          WireResponse(RequestID.Num(2), Some(2.asJson), None),
          WireResponse(RequestID.Num(3), Some(1.asJson), None),
          WireResponse(RequestID.Num(4), Some(2.asJson), None)
        )
      )
    )

    remote.process(request).flatMap(obtained => IO(assertEquals(obtained, expected)))
  }

  test("batched requests when primary is healthy but some responses are in error 2") {
    val remote = RemoteClient(
      JrpcFailover(
        primary = EmptyResultErrorRemoteMock(1, healthy = true),
        secondary = HttpRemoteMock(2, healthy = true),
        _.result.isEmpty
      )
    )

    val request = someRequest.copy(body =
      Bag.Multiple(
        NonEmptyList.of(
          mkJrpcRequest("method1", id = 1),
          mkJrpcRequest("method1", id = 2),
          mkJrpcRequest("method2", id = 3),
          mkJrpcRequest("method2", id = 4)
        )
      )
    )

    val expected = Some(
      CompiledResponse(
        200,
        HashSet(
          WireResponse(RequestID.Num(1), Some("remote 1".asJson), jrpcError(1.asJson)),
          WireResponse(RequestID.Num(2), Some(2.asJson), None),
          WireResponse(RequestID.Num(3), Some("remote 1".asJson), jrpcError(1.asJson)),
          WireResponse(RequestID.Num(4), Some(2.asJson), None)
        )
      )
    )

    remote.process(request).flatMap(obtained => IO(assertEquals(obtained, expected)))
  }

}

object JrpcFailoverTest:

  def jrpcError(data: Json): Option[JrpcError] =
    JrpcError(1, "fake", data.some).some

  case class ErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
      OptionT.liftF(IO.println(s"ErrorRemoteMock $req")) *>
        OptionT.pure(
          HttpResponse(
            200,
            Stream(JrpcResponse(WireResponse(RequestID.Num(i), None, jrpcError(Json.Null)), req.body.toNel.head))
          )
        )

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class SemiErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
      val body = req.body.map(r =>
        JrpcResponse(
          WireResponse(
            r.id,
            Some(i.asJson),
            r.id match
              case RequestID.Num(id) if id % 2 == 0 => jrpcError(Json.Null)
              case _ => None
          ),
          r
        )
      )
      OptionT.liftF(IO.println(s"$req -> 200 $body")) *>
        OptionT.pure(HttpResponse(200, Stream.emits(body.toList)))

    override def healthCheck: IO[Boolean] = IO.pure(healthy)

  case class EmptyResultErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] = OptionT.pure(
      HttpResponse(
        200,
        Stream
          .emits(req.body.toList)
          .map(r =>
            JrpcResponse(
              WireResponse(
                r.id,
                r.id match
                  case RequestID.Num(id) if id % 2 == 1 => Some(s"remote $i".asJson)
                  case _ => None
                ,
                jrpcError(i.asJson)
              ),
              r
            )
          )
      )
    )

    override def healthCheck: IO[Boolean] = IO.pure(healthy)
