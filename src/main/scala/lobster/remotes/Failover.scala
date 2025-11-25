package lobster
package remotes

import cats.effect.IO

class Failover(primary: Remote, secondary: Remote) extends Remote:

  val delegate = Failover2(primary, secondary)

  override def apply(req: HttpRequest): IO[RouteResult] = delegate(req)

  override def healthCheck: IO[Boolean] = delegate.healthCheck

  override def dependencies: Map[String, Remote] = Map(
    "Primary 1️⃣"   -> primary,
    "Secondary 2️⃣" -> secondary
  )
