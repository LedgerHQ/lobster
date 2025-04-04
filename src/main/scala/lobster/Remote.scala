package lobster

import cats.effect.IO

trait Remote:
  def apply(req: HttpRequest): IO[Response]
  def healthCheck: IO[Boolean]
