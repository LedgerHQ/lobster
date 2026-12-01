// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.streams

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import fs2.Stream

class PassOrGroupTest extends munit.CatsEffectSuite:

  test("emits Left elements immediately without waiting for stream completion") {
    for
      gate <- Deferred[IO, Unit]
      source = Stream.emits(List(1, 2)) ++ Stream.eval(gate.get).drain ++ Stream.emit(3)
      pipe   = passOrGroup[IO, Int, Int](Left(_))(nel => Stream.emits(nel.toList))
      firstTwo <- source.through(pipe).take(2).compile.toList
    yield assertEquals(firstTwo, List(1, 2))
  }

  test("preserves order of grouped Right elements and invokes onGroup once at the end") {
    for
      calls <- Ref.of[IO, List[List[Int]]](Nil)
      pipe = passOrGroup[IO, Int, Int](n => if n % 2 == 0 then Right(n) else Left(n)) { nel =>
        Stream.exec(calls.update(_ :+ nel.toList)) ++ Stream.emits(nel.toList.map(_ * 10))
      }
      out      <- Stream.emits(List(1, 2, 3, 4, 5)).through(pipe).compile.toList
      recorded <- calls.get
    yield
      assertEquals(out, List(1, 3, 5, 20, 40))
      assertEquals(recorded, List(List(2, 4)))
  }

  test("does not invoke onGroup when no Right elements are present") {
    for
      called <- Ref.of[IO, Boolean](false)
      pipe = passOrGroup[IO, Int, Int](Left(_))(_ => Stream.exec(called.set(true)))
      out    <- Stream.emits(List(1, 2, 3)).through(pipe).compile.toList
      wasRun <- called.get
    yield
      assertEquals(out, List(1, 2, 3))
      assertEquals(wasRun, false)
  }
