package lobster

import cats.effect.IO
import cats.syntax.all.*
import lobster.Fallback.UsingFallback
import lobster.events.Event
import lobster.events.EventBus
class Fallback(primary: Remote, secondary: Remote, publish: Event => IO[Unit]) extends Remote:
  override def apply(req: HttpRequest): IO[HttpResponse] =
    select.flatMap(_.fold(Error.NoRemoteAvailable.pure[IO])(_.apply(req)))

  override def healthCheck: IO[Boolean] = select.map(_.isDefined)

  private def select: IO[Option[Remote]] =
    primary.healthCheck.flatMap:
      case true => primary.some.pure[IO]
      case false =>
        secondary.healthCheck.flatMap:
          case true  => publish(UsingFallback) *> secondary.some.pure[IO]
          case false => None.pure[IO]

object Fallback:
  case object UsingFallback extends Event
  def apply(primary: Remote, secondary: Remote)(using publish: Event => IO[Unit] = EventBus.noopPublish): Remote =
    new Fallback(primary, secondary, publish)
