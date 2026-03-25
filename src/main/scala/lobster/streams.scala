// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package streams

import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import fs2.Stream

private def emit(r: LazyResponse): Stream[IO, Chunk[Byte]] =
  Stream.fromIterator[IO](r.raw.iterator, 1)

def encode(shape: Shape): Pipe[IO, LazyResponse, Chunk[Byte]] =
  shape match
    case Shape.Single   => responses => responses.flatMap(emit)
    case Shape.Multiple =>
      val open  = Chunk.array("[".getBytes("UTF-8"))
      val comma = Chunk.array(",".getBytes("UTF-8"))
      val close = Chunk.array("]".getBytes("UTF-8"))
      responses =>
        responses
          .map(emit)
          .intersperse(Stream.emit(comma))
          .flatten
          .cons1(open)
          .append(Stream.emit(close))
