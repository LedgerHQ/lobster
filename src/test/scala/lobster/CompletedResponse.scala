// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import io.circe.Encoder
import io.circe.Json
import io.circe.syntax.*
import org.http4s.Status
import scala.collection.immutable.HashSet

case class CompletedResponse(status: Status, body: HashSet[Json])
object CompletedResponse:

  def fromHttpResponse(response: HttpResponse): IO[CompletedResponse] =
    response.body
      .through(ResponseFrameTestSupport.toJson)
      .compile
      .to(HashSet)
      .map(CompletedResponse(response.status, _))

  def simpleMockWithID[A: Encoder](id: RequestID, body: A): CompletedResponse =
    val idJson = id match
      case RequestID.Num(v) => v.asJson
      case RequestID.Txt(v) => v.asJson
    val json = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> idJson, "result" -> body.asJson)
    CompletedResponse(Status.Ok, HashSet(json))

  def simpleMock[A: Encoder](body: A): CompletedResponse =
    simpleMockWithID(RequestID.Num(1), body)
