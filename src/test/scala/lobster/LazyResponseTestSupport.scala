// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.RaiseThrowable
import fs2.Stream
import io.circe.Json
import io.circe.parser

/**
 * Test-only utilities for decoding [[ResponseFrame]] streams back to structured types.
 *
 * These methods allocate and should never be used in the main forwarding pipeline.
 */
object ResponseFrameTestSupport:

  /**
   * Accumulates [[ResponseFrame.Header]], [[ResponseFrame.Body]], and [[ResponseFrame.BodyEnd]]
   * bytes between object boundaries and parses each complete object to [[io.circe.Json]].
   * Object boundaries are [[ResponseFrame.BodyEnd]].
   */
  def toJson[F[_]: RaiseThrowable]: Pipe[F, ResponseFrame, Json] =
    def go(s: Stream[F, ResponseFrame], acc: Chunk[Byte]): Pull[F, Json, Unit] =
      s.pull.uncons1.flatMap:
        case Some((frame, rest)) =>
          frame match
            case ResponseFrame.Header(bytes, _, _) =>
              go(rest, acc ++ bytes)
            case ResponseFrame.Body(bytes, _, _) =>
              go(rest, acc ++ bytes)
            case ResponseFrame.ErrorHeader(bytes, _) =>
              go(rest, acc ++ bytes)
            case ResponseFrame.ErrorBody(bytes, _) =>
              go(rest, acc ++ bytes)
            case ResponseFrame.BodyEnd(bytes, _, _) =>
              parseChunk(acc ++ bytes) match
                case Right(json) => Pull.output1(json) >> go(rest, Chunk.empty)
                case Left(err)   => Pull.raiseError[F](err)
            case ResponseFrame.ErrorBodyEnd(bytes, _, _) =>
              parseChunk(acc ++ bytes) match
                case Right(json) => Pull.output1(json) >> go(rest, Chunk.empty)
                case Left(err)   => Pull.raiseError[F](err)
        case None => Pull.done

    stream => go(stream, Chunk.empty).stream

  private def parseChunk(raw: Chunk[Byte]): Either[io.circe.ParsingFailure, Json] =
    parser.parse(new String(raw.toArray, "UTF-8"))
