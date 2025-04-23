package lobster

import cats.effect.IO
import io.circe.Encoder
import io.circe.syntax.*
import scala.collection.immutable.HashSet

case class CompletedResponse(status: Int, body: HashSet[WireResponse])

object CompletedResponse:

  def fromHttpResponse(response: HttpResponse): IO[CompletedResponse] =
    response.body.compile.to(HashSet).map { body =>
      CompletedResponse(response.statusCode, body)
    }

  def simpleMockWithID[A: Encoder](id: RequestID, body: A): CompletedResponse =
    CompletedResponse(200, HashSet(WireResponse(id, Some(body.asJson), None)))

  def simpleMock[A: Encoder](body: A): CompletedResponse =
    simpleMockWithID(RequestID.Num(1), body)
