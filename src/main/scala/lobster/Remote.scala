package lobster

import cats.effect.IO

trait Remote:
  def apply(req: HttpRequest): IO[RouteResult]
  def healthCheck: IO[Boolean]

enum RouteResult:
  case NotFound
  case Found(response: HttpResponse)

  def toOption: Option[HttpResponse] = this match
    case RouteResult.NotFound   => None
    case RouteResult.Found(res) => Some(res)
