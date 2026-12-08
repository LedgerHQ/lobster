// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.Clock
import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import fs2.concurrent.Signal
import fs2.concurrent.SignallingRef
import scala.concurrent.duration.FiniteDuration

type Check = Signal[IO, Health]

object Check:
  val always: Check = Signal.constant[IO, Health](Health.alwaysEnabled)
  val never: Check  = Signal.constant[IO, Health](Health.alwaysDisabled)

  def constant(health: Health): Check = Signal.constant[IO, Health](health)

  def apply(value: Boolean): Check =
    if value then always else never

  def anyOf(signals: Iterable[Check]): Check =
    val list = signals.toList
    if list.isEmpty then never
    else list.sequence.map(Health.Any(_))

  def allOf(signals: Iterable[Check]): Check =
    val list = signals.toList
    if list.isEmpty then always
    else list.sequence.map(Health.All(_))

  def named(name: String, signal: Check): Check =
    signal.map(Health.Named(name, _))

  def periodic(period: FiniteDuration)(action: IO[Boolean]): ResourceIO[Check] =
    SignallingRef
      .of[IO, Health](Health.probe(up = false))
      .toResource
      .flatTap: ref =>
        (for
          res <- action.attempt
          now <- Clock[IO].realTimeInstant
          up = res.getOrElse(false)
          _ <- ref.set(Health.probe(up, Some(now)))
        yield ())
          .andWait(period)
          .foreverM
          .background
          .void

extension (self: Check)
  def ||(other: Check): Check  = (self, other).mapN((a, b) => Health.Any(List(a, b)))
  def &&(other: Check): Check  = (self, other).mapN((a, b) => Health.All(List(a, b)))
  def isAvailable: IO[Boolean] = self.get.map(HealthPolicy.isAvailable)
