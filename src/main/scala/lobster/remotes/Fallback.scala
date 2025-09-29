package lobster
package remotes

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import lobster.HttpRequest
import lobster.Remote

class Fallback(primary: Remote, secondary: Remote) extends Remote:

  override def apply(req: HttpRequest): Resource[IO, RouteResult] =
    primary.healthCheck.toResource.flatMap:
      case true => primary(req)
      case false =>
        secondary.healthCheck.toResource.flatMap:
          case true  => secondary(req)
          case false => RouteResult.NotFound.pure

  override def healthCheck: IO[Boolean] =
    (primary.healthCheck, secondary.healthCheck).mapN(_ || _)
