// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import io.circe.Encoder
import io.circe.syntax.*
import org.http4s.Status
import scala.collection.immutable.HashSet

case class CompletedResponse(status: Status, body: HashSet[WireResponse])
object CompletedResponse:

  def fromHttpResponse(response: HttpResponse): IO[CompletedResponse] =
    response.body.through(LazyResponse.toWireResponses).compile.to(HashSet).map { body =>
      CompletedResponse(response.status, body)
    }

  def simpleMockWithID[A: Encoder](id: RequestID, body: A): CompletedResponse =
    CompletedResponse(Status.Ok, HashSet(WireResponse(id, Some(body.asJson), None)))

  def simpleMock[A: Encoder](body: A): CompletedResponse =
    simpleMockWithID(RequestID.Num(1), body)
