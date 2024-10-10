package lobster

import cats.effect.IO
import cats.syntax.all.*

class Fallback(primary: Remote, secondary: Remote) extends Remote:
  override def apply(req: HttpRequest): IO[HttpResponse] =
    select.flatMap(_.fold(Error.NoRemoteAvailable.pure[IO])(_.apply(req)))

  override def healthCheck: IO[Boolean] = select.map(_.isDefined)

  private def select: IO[Option[Remote]] =
    primary.healthCheck.flatMap:
      case true => primary.some.pure[IO]
      case false =>
        secondary.healthCheck.flatMap:
          case true  => secondary.some.pure[IO]
          case false => None.pure[IO]
