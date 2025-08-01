package lobster.desc

import scala.concurrent.duration.*

enum HealthCheckDesc:
  case AlwaysEnabled
  case AlwaysDisabled
  case Periodic(action: HealthCheckActionDesc, period: FiniteDuration)
