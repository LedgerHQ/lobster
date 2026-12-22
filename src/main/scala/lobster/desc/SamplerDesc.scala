// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration

final case class SamplerDesc(
    salt: String,
    maxDuration: FiniteDuration = 5.minutes
):
  override def toString: String = s"SamplerDesc(salt=<redacted>, maxDuration=$maxDuration)"
