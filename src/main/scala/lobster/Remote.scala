package lobster

import cats.effect.IO
import cats.effect.kernel.Resource

trait Remote:
  def apply(req: HttpRequest): Resource[IO, RouteResult]
  def healthCheck: IO[Boolean]

enum RouteResult:
  case NotFound
  case Found(response: HttpResponse)

  def toOption: Option[HttpResponse] = this match
    case RouteResult.NotFound   => None
    case RouteResult.Found(res) => Some(res)
