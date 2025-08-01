package lobster.desc

import lobster.WireRequest

enum HealthCheckActionDesc:
  case CheckHttp(path: String)
  case CheckJrpc(request: WireRequest)
