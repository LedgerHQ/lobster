package lobster

import cats.data.WriterT
import cats.effect.IO
import cats.syntax.all.*
import lobster.Fallback.UsingFallback

class Fallback(primary: Remote, secondary: Remote) extends Remote:
  override def apply(req: HttpRequest): IO[HttpResponse] =
    (select.flatMap:
      case Some(remote) => remote.apply2(req)
      case None => WriterT.value(Error.NoRemoteAvailable)).value  
      
  override def apply2(req: HttpRequest): ResponseR =
    WriterT.liftF(apply(req))

  override def healthCheck: IO[Boolean] = select.map(_.isDefined).value

  private def select: WriterT[IO, List[Event], Option[Remote]] =
    WriterT.liftF(primary.healthCheck).flatMap:
      case true => WriterT.value(primary.some)
      case false =>
        WriterT.liftF(secondary.healthCheck).flatMap:
          case true  => WriterT.value(secondary.some).tell(List(UsingFallback))
          case false => WriterT.value(None)

object Fallback:
  case object UsingFallback extends Event
  def apply(primary: Remote, secondary: Remote): Remote =
    new Fallback(primary, secondary)
