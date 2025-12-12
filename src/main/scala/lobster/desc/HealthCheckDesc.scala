// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.*

enum HealthCheckDesc:
  case AlwaysEnabled
  case AlwaysDisabled
  case Periodic(action: HealthCheckActionDesc, period: FiniteDuration)
