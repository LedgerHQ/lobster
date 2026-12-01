// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.streams

import cats.effect.Deferred
import cats.effect.IO
import fs2.Chunk
import fs2.Stream

class GroupAdjacentWhenTest extends munit.CatsEffectSuite:

  test("emits non-matching elements immediately without waiting for stream completion") {
    for
      gate <- Deferred[IO, Unit]
      source = Stream.emits(List(1, 2)) ++ Stream.eval(gate.get).drain ++ Stream.emit(3)
      firstTwo <- source.through(groupAdjacentWhen[IO, Int](_ < 0)).take(2).compile.toList
    yield assertEquals(firstTwo, List(Left(1), Left(2)))
  }

  test("groups contiguous matching elements across chunk boundaries while preserving order") {
    val source =
      Stream.chunk(Chunk(1, 2, 4)) ++
        Stream.chunk(Chunk(6, 3, 5)) ++
        Stream.chunk(Chunk(8, 10))
    source
      .through(groupAdjacentWhen[IO, Int](_ % 2 == 0))
      .compile
      .toList
      .map { out =>
        val normalized = out.map(_.map(_.toList))
        assertEquals(
          normalized,
          List(Left(1), Right(List(2, 4, 6)), Left(3), Left(5), Right(List(8, 10)))
        )
      }
  }

  test("respects limit on contiguous matching runs") {
    val source = Stream.chunk(Chunk(2, 4, 6, 8, 10, 1)) ++ Stream.chunk(Chunk(12, 14, 16))
    source
      .through(groupAdjacentWhenLimit[IO, Int](limit = 2)(_ % 2 == 0))
      .compile
      .toList
      .map { out =>
        val normalized = out.map(_.map(_.toList))
        assertEquals(
          normalized,
          List(
            Right(List(2, 4)),
            Right(List(6, 8)),
            Right(List(10)),
            Left(1),
            Right(List(12, 14)),
            Right(List(16))
          )
        )
      }
  }

  test("works on infinite streams") {
    Stream
      .iterate(1)(_ + 1)
      .through(groupAdjacentWhen[IO, Int](_ % 3 == 0))
      .take(5)
      .compile
      .toList
      .map { out =>
        val normalized = out.map(_.map(_.toList))
        assertEquals(normalized, List(Left(1), Left(2), Right(List(3)), Left(4), Left(5)))
      }
  }
