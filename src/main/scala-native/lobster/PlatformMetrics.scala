// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import org.typelevel.otel4s.metrics.Meter
import scala.annotation.unused

private[lobster] object PlatformMetrics:
  def runtimeMetrics(@unused meter: Meter[IO]): Resource[IO, Unit] =
    Resource.unit[IO]
