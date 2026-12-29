// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import lobster.ErrorContext
import lobster.IDContext
import lobster.RequestBody
import lobster.ResponseFrame
import lobster.RPCRequest
import lobster.WireRequest
import lobster.response.streams.groupAdjacentWhen

private[response] object Retry:
  private type Decision = Either[Chunk[ResponseFrame], WireRequest]

  def apply(
      input: Stream[IO, ResponseFrame],
      req: RPCRequest,
      eligible: ErrorContext => Boolean,
      retry: RequestBody => Stream[IO, ResponseFrame]
  ): Stream[IO, ResponseFrame] =
    // None means that output has started. Never retry after forwarding the first byte.
    // Keep at most one candidate error until its ID arrives, then group requests, not payloads.
    val decisions = ResponseStream
      .perObject[Option[Vector[ResponseFrame]], Decision](
        ResponseStream.checked(input),
        Some(Vector.empty)
      ) { (held, frame) =>
        def forward = (None, Some(Left(Chunk.singleton(frame))))
        (held, frame) match
          case (Some(_), ResponseFrame.ErrorHeader(_, err)) if eligible(err) => (Some(Vector(frame)), None)
          case (Some(prefix), _: ResponseFrame.ErrorBody)                    => (Some(prefix :+ frame), None)
          case (Some(prefix), ResponseFrame.ErrorBodyEnd(_, id, err))        =>
            val wire = id match
              case c: IDContext.Found if eligible(err) => req.byID.get(c.value)
              case _                                   => None
            (None, Some(wire.toRight(Chunk.from(prefix :+ frame))))
          case _ => forward
      }
      .flatMap(batch => Stream.emits(batch.events))

    decisions.groupAdjacentWhen(_.isRight).chunks.flatMap { chunk =>
      if chunk.forall(_.isLeft) then Stream.chunk(chunk.collect { case Left(Left(fs)) => fs }.flatMap(identity))
      else
        Stream.chunk(chunk).flatMap {
          case Left(Left(frames)) => Stream.chunk(frames)
          case Left(Right(wire))  => retry(RequestBody.single(wire))
          case Right(group)       =>
            val calls = group.collect { case Right(wire) => wire }
            retry(if calls.size == 1 then RequestBody.single(calls(0)) else RequestBody.fromChunk(calls))
        }
    }
