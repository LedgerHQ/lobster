// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package streams

import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import fs2.Stream

private def emitRaw(r: LazyResponse): Stream[IO, Chunk[Byte]] =
  Stream.fromIterator[IO](r.raw.iterator, 1)

def encodeRaw(shape: Shape): Pipe[IO, LazyResponse, Chunk[Byte]] =
  shape match
    case Shape.Single   => responses => responses.flatMap(emitRaw)
    case Shape.Multiple =>
      val open  = Chunk.array("[".getBytes("UTF-8"))
      val comma = Chunk.array(",".getBytes("UTF-8"))
      val close = Chunk.array("]".getBytes("UTF-8"))
      responses =>
        Stream.emit(open) ++
          responses.zipWithIndex.flatMap { (r, i) =>
            if i == 0L then emitRaw(r)
            else Stream.emit(comma) ++ emitRaw(r)
          } ++
          Stream.emit(close)
