// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Pipe
import fs2.RaiseThrowable
import fs2.Stream
import fs2.data.json.Token
import fs2.data.json.circe.*
import lobster.circe.given

case class LazyResponse[F[_]](errored: Boolean, id: RequestID, tokens: Stream[F, Token])

object LazyResponse:
  def fromWireResponse[F[_]](wr: WireResponse): LazyResponse[F] =
    val tokens = Stream(wr).through(fs2.data.json.codec.serialize)
    LazyResponse(wr.error.isDefined, wr.id, tokens)

  def fromWireResponses[F[_]]: Pipe[F, WireResponse, LazyResponse[F]] =
    _.map(fromWireResponse[F])

  def toWireResponses[F[_]: RaiseThrowable]: Pipe[F, LazyResponse[F], WireResponse] =
    _.flatMap(response => response.tokens.through(fs2.data.json.codec.deserialize))
