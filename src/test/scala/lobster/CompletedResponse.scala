package lobster

import cats.effect.IO
import io.circe.Encoder
import io.circe.syntax.*
import org.http4s.Status
import org.http4s.Uri
import scala.collection.immutable.HashSet

case class CompletedResponse(status: Status, body: HashSet[WireResponse], backendNames: Set[Uri] = Set.empty)
object CompletedResponse:

  def fromHttpResponse(response: HttpResponse): IO[CompletedResponse] =
    response.body.compile.to(HashSet).map { body =>
      CompletedResponse(response.status, body, response.backendNames)
    }

  def simpleMockWithID[A: Encoder](id: RequestID, body: A, backendNames: Set[Uri] = Set.empty): CompletedResponse =
    CompletedResponse(Status.Ok, HashSet(WireResponse(id, Some(body.asJson), None)), backendNames)

  def simpleMock[A: Encoder](body: A, backendNames: Set[Uri] = Set.empty): CompletedResponse =
    simpleMockWithID(RequestID.Num(1), body, backendNames)
