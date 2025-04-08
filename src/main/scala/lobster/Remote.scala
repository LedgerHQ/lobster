package lobster

import cats.data.OptionT
import cats.effect.IO

trait Remote:
  def apply(req: HttpRequest): OptionT[IO, HttpResponse]
  def healthCheck: IO[Boolean]
