package lobster.desc

import lobster.JrpcResponseFilter
import lobster.Version

enum RemoteDesc:
  case Endpoint(
      name: String,
      uri: String,
      path: Option[String],
      authToken: Option[String],
      healthDesc: HealthCheckDesc,
      version: Version,
      ignoreInvalidCert: Boolean = false
  )
  case LoadBalancer(remotes: List[(RemoteDesc, Int)])
  case FallBack(primary: RemoteDesc, fallback: RemoteDesc)
  case JrpcFailover(primary: RemoteDesc, fallback: RemoteDesc, filter: JrpcResponseFilter)
  case Switch(remotes: List[(String, RemoteDesc)], default: RemoteDesc)
  case Rewrite(remote: RemoteDesc, mapping: Map[String, String])
