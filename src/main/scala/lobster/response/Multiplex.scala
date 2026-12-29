// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import Framing.Phase
import cats.effect.IO
import cats.effect.Ref
import cats.effect.std.Semaphore
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import lobster.ResponseFrame

/**
 * Keep a permit until the last frame of the object, even when it spans several chunks.
 */
private[response] def synchronize(sem: Semaphore[IO]): Pipe[IO, ResponseFrame, ResponseFrame] =
  stream =>
    Stream.eval(Ref.of[IO, Boolean](false)).flatMap { held =>
      val acquire = IO.uncancelable(poll => poll(sem.acquire) *> held.set(true))
      val release = IO.uncancelable(_ => held.getAndSet(false).flatMap(wasHeld => IO.whenA(wasHeld)(sem.release)))
      def process(chunk: Chunk[ResponseFrame], idx: Int, phase: Phase): Pull[IO, ResponseFrame, Phase] =
        if idx == chunk.size then Pull.pure(phase)
        else
          val frame = chunk(idx)
          val edge  = Framing.step(phase, frame)
          if edge.interrupts(phase) then Pull.raiseError[IO](Framing.invalid)
          else
            val before = if phase == Phase.Idle then Pull.eval(acquire) else Pull.done
            val after  = if edge.next == Phase.Idle then Pull.eval(release) else Pull.done
            before >> Pull.output1(frame) >> after >> process(chunk, idx + 1, edge.next)
      def go(s: Stream[IO, ResponseFrame], phase: Phase): Pull[IO, ResponseFrame, Unit] =
        s.pull.uncons.flatMap:
          case None if phase != Phase.Idle => Pull.raiseError[IO](Framing.truncated)
          case None                        => Pull.done
          case Some((chunk, rest)) if phase == Phase.Idle && Framing.advance(chunk, phase).contains(Phase.Idle) =>
            Pull.eval(acquire) >> Pull.output(chunk) >> Pull.eval(release) >> go(rest, Phase.Idle)
          case Some((chunk, rest)) => process(chunk, 0, phase).flatMap(next => go(rest, next))
      go(stream, Phase.Idle).stream.onFinalize(release)
    }
