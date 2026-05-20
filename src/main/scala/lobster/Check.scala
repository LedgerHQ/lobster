// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import fs2.concurrent.Signal
import fs2.concurrent.SignallingRef
import scala.concurrent.duration.FiniteDuration

type Check = Signal[IO, Boolean]

object Check:
  val always: Check = Signal.constant[IO, Boolean](true)
  val never: Check  = Signal.constant[IO, Boolean](false)

  def apply(value: Boolean): Check = Signal.constant[IO, Boolean](value)

  def anyOf(checks: Iterable[Check]): Check = checks.foldLeft(never)(_ || _)
  def allOf(checks: Iterable[Check]): Check = checks.foldLeft(always)(_ && _)

  def periodic(period: FiniteDuration)(action: IO[Boolean]): ResourceIO[Check] =
    SignallingRef
      .of[IO, Boolean](false)
      .toResource
      .flatTap: ref =>
        action.attempt
          .flatMap:
            case Right(v) => ref.set(v)
            case Left(_)  => ref.set(false)
          .andWait(period)
          .foreverM
          .background
          .void

  extension (self: Check)
    def ||(other: Check): Check = (self, other).mapN(_ || _)
    def &&(other: Check): Check = (self, other).mapN(_ && _)
