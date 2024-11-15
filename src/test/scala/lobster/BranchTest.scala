package lobster

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import lobster.Branch.*
import lobster.Fixtures.*
import lobster.events.EventBus
import munit.CatsEffectSuite

class BranchTest extends CatsEffectSuite {

  val matchMethod          = "method"
  val matchRequest         = JrpcRequest(id = 1, method = matchMethod, params = Json.Null)
  val matchParam           = "param" -> "value"
  val reqBoth              = HttpRequest(uri = "uri", body = matchRequest.pure, queryParams = Map(matchParam))
  val reqNotMatchingMethod = reqBoth.copy(body = matchRequest.copy(method = "not matching method").pure)
  val p1                   = Branch.Predicate.method(matchMethod)
  val p2                   = Branch.Predicate.queryParam(matchParam)

  def mkRemote(p: Predicate) =
    Branch(p, RemoteMock(1, healthy = true), RemoteMock(2, healthy = true))(using EventBus.noopPublish)

  val `remote&&` = mkRemote(p1 && p2)

  test("method predicate") {
    for {
      // homogeneous multi method case
      multiMethodHomogeneous <- reqBoth.copy(body = List(matchRequest, matchRequest)).pure[IO]
      _                      <- assertIO(`remote&&`(multiMethodHomogeneous), R(1))

      // heterogeneous multi method case
      multiMethodHeterogeneous = reqBoth.copy(body =
        List(matchRequest, matchRequest.copy(method = "not matching method"))
      )
      _ <- assertIO(`remote&&`(multiMethodHeterogeneous), R(2))

      // empty body case
      emptyBody = reqBoth.copy(body = List.empty)
      _ <- assertIO(`remote&&`(emptyBody), R(2))
    } yield ()
  }

  test("can combine predicates with && (matching case)") {
    for {
      _ <- assertIO(`remote&&`(reqBoth), R(1))
      _ <- assertIO(`remote&&`(reqNotMatchingMethod), R(2))
    } yield ()
  }

  val notGoodValue = "param" -> "not good value"
  List(Map.empty, Map(notGoodValue), Map("not good param" -> "value")).foreach: param =>
    test("can combine predicates with && (not matching param case)"):
      assertIO(`remote&&`(reqBoth.copy(queryParams = param)), R(2))

  val `remote||` = mkRemote(p1 || p2)
  test("can combine predicates with || (matching case)") {
    val reqNotMatchingParam   = reqBoth.copy(queryParams = Map(notGoodValue))
    val absolutelyNotMatching = reqNotMatchingMethod.copy(queryParams = Map(notGoodValue))
    for {
      _ <- assertIO(`remote||`(reqBoth), R(1))
      _ <- assertIO(`remote||`(reqNotMatchingMethod), R(1))
      _ <- assertIO(`remote||`(reqNotMatchingParam), R(1))
      _ <- assertIO(`remote||`(absolutelyNotMatching), R(2))
    } yield ()
  }
}
