package lobster

import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import io.circe.Json
import lobster.Branch.*
import lobster.Fixtures.*
import lobster.events.Event
import lobster.events.EventBus
import munit.CatsEffectSuite
import pillars.*

class BranchTest extends CatsEffectSuite {

  val matchMethod     = "method"
  val matchRequest    = JrpcRequest(id = 1, method = matchMethod, params = Json.Null)
  val matchParam      = "param" -> "value"
  val reqBoth         = HttpRequest(uri = "uri", body = matchRequest.pure, queryParams = Map(matchParam))
  val reqNotMatchingM = reqBoth.copy(body = matchRequest.copy(method = "not matching method").pure)
  val pM              = Branch.Predicate.method(matchMethod)
  val pQ              = Branch.Predicate.queryParam(matchParam)

  def mkRemote(p: Predicate, publisher: Event => IO[Unit] = EventBus.noopPublish) =
    Branch(p, RemoteMock(1, healthy = true), RemoteMock(2, healthy = true))(using publisher)

  val remoteAnd = mkRemote(pM && pQ)

  def captureEvents(ref: Ref[IO, List[Event]])(event: Event) = ref.update(_ :+ event)
  test("method predicate") {
    for {
      // homogeneous multi method case
      multiMethodHomogeneous <- reqBoth.copy(body = List(matchRequest, matchRequest)).pure[IO]
      _                      <- assertIO(remoteAnd(multiMethodHomogeneous), R(1))

      // heterogeneous multi method case
      notMatchingRequest       = matchRequest.copy(method = "not matching method")
      multiMethodHeterogeneous = reqBoth.copy(body = List(matchRequest, notMatchingRequest))
      _ <- assertIO(remoteAnd(multiMethodHeterogeneous), R(2))
      _ <- IO.println(s"version: ${BuildInfo.version}")

      // empty body case
      emptyBody = reqBoth.copy(body = List.empty)
      _ <- assertIO(remoteAnd(emptyBody), R(2))

      // events published in case of predicate matching
      events          = Ref.unsafe[IO, List[Event]](List.empty)
      remoteCapturing = mkRemote(pM && pQ, captureEvents(events))
      _ <- assertIO(remoteCapturing(reqBoth), R(1))
      _ <- assertIO(events.get, List(MethodSwitch(List("method"))))

      // events not published in case of predicate not matching
      events          = Ref.unsafe[IO, List[Event]](List.empty)
      remoteCapturing = mkRemote(pM && pQ, captureEvents(events))
      _ <- assertIO(remoteCapturing(reqNotMatchingM), R(2))
      _ <- assertIO(events.get, List.empty)

    } yield ()
  }

  test("can combine predicates with && (matching case)") {
    for {
      _ <- assertIO(remoteAnd(reqBoth), R(1))
      _ <- assertIO(remoteAnd(reqNotMatchingM), R(2))
    } yield ()
  }

  val notGoodValue = "param" -> "not good value"
  List(Map.empty, Map(notGoodValue), Map("not good param" -> "value")).foreach: param =>
    test("can combine predicates with && (not matching param case)"):
      assertIO(remoteAnd(reqBoth.copy(queryParams = param)), R(2))

  val `remote||` = mkRemote(pM || pQ)
  test("can combine predicates with || (matching case)") {
    val reqNotMatchingParam   = reqBoth.copy(queryParams = Map(notGoodValue))
    val absolutelyNotMatching = reqNotMatchingM.copy(queryParams = Map(notGoodValue))
    for {
      _ <- assertIO(`remote||`(reqBoth), R(1))
      _ <- assertIO(`remote||`(reqNotMatchingM), R(1))
      _ <- assertIO(`remote||`(reqNotMatchingParam), R(1))
      _ <- assertIO(`remote||`(absolutelyNotMatching), R(2))

      // events published in case of predicate matching
      events          = Ref.unsafe[IO, List[Event]](List.empty)
      remoteCapturing = mkRemote(pM || pQ, captureEvents(events))
      _ <- assertIO(remoteCapturing(reqBoth), R(1))
      _ <- assertIO(events.get, List(MethodSwitch(List("method"))))

      // events not published in case of predicate not matching
      events          = Ref.unsafe[IO, List[Event]](List.empty)
      remoteCapturing = mkRemote(pM || pQ, captureEvents(events))
      _ <- assertIO(remoteCapturing(reqNotMatchingM), R(1))
      _ <- assertIO(events.get, List.empty)
    } yield ()
  }
}
