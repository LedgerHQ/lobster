// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
import lobster.desc.StoreBackpressureDesc
import lobster.remotes.StoreInstruments.Result

/**
 * One slot per batch read or write. An asynchronous writer owns its slot until completion.
 */
final class StoreBackpressure private (
    val permit: Resource[IO, Boolean],
    private[remotes] val continuation: Resource[IO, Unit]
):
  private[lobster] def read[A](run: IO[A]): IO[Either[Result.Skipped, A]] =
    permit.use {
      case true  => run.map(Right(_))
      case false => IO.pure(Left(StoreBackpressure.saturated))
    }

object StoreBackpressure:
  private[remotes] val saturated: Result.Skipped = Result.Skipped("concurrency")
  val unlimited: StoreBackpressure               = StoreBackpressure(Resource.pure(true), Resource.unit)

  def make(desc: Option[StoreBackpressureDesc]): IO[StoreBackpressure] = desc match
    case None        => IO.pure(unlimited)
    case Some(limit) =>
      IO.fromEither(limit.validate.left.map(new IllegalArgumentException(_))) *>
        Semaphore[IO](limit.maxConcurrent.toLong).map { slots =>
          // A response already in progress cannot fall back upstream. Wait for its next read slot.
          StoreBackpressure(
            Resource.make(slots.tryAcquire)(acquired => IO.whenA(acquired)(slots.release)),
            slots.permit
          )
        }
