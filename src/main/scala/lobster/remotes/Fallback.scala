package lobster.remotes

import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import lobster.HttpRequest
import lobster.HttpResponse
import lobster.Remote
import lobster.events.Event
import lobster.remotes.Fallback.UsingFallback

class Fallback(primary: Remote, secondary: Remote, publish: Event => IO[Unit]) extends Remote:
  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    select.flatMap(remote => remote(req))

  override def healthCheck: IO[Boolean] = select.isDefined

  val selectP = OptionT.whenM(primary.healthCheck)(primary.pure[IO])
  val selectS = OptionT.whenM(secondary.healthCheck)(publish(UsingFallback).as(secondary))

  val select = (selectP orElse selectS)

object Fallback:
  case object UsingFallback extends Event
  def apply(primary: Remote, secondary: Remote)(using publish: Event => IO[Unit]): Remote =
    new Fallback(primary, secondary, publish)
