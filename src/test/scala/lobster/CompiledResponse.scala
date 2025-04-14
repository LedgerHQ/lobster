package lobster

import cats.effect.IO
import io.circe.Encoder
import io.circe.syntax.*
import scala.collection.immutable.HashSet

case class CompiledResponse(status: Int, body: HashSet[WireResponse])

object CompiledResponse:

  def fromHttpResponse(response: HttpResponse): IO[CompiledResponse] =
    response.body.map(_.wire).compile.to(HashSet).map { body =>
      CompiledResponse(response.statusCode, body)
    }

  def simpleMockWithID[A: Encoder](id: RequestID, body: A): CompiledResponse =
    CompiledResponse(200, HashSet(WireResponse(id, Some(body.asJson), None)))

  def simpleMock[A: Encoder](body: A): CompiledResponse =
    simpleMockWithID(RequestID.Num(1), body)
