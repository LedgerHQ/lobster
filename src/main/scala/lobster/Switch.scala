package lobster
import cats.effect.IO
import cats.syntax.all.*
import lobster.Switch.MethodSwitch
import lobster.events.*

class Switch(switch: Map[Method, Remote], default: Remote, publish: Event => IO[Unit]) extends Remote:
  override def apply(req: HttpRequest): IO[Response] =
    val methods = req.body.map(_.method).distinct
    methods.map(switch.getOrElse(_, default)).distinct match
      case Nil                                => Error.NoRemoteAvailable.pure
      case remote :: Nil if remote != default => publish(MethodSwitch(methods)) *> remote(req)
      case _                                  => default(req)

object Switch:
  case class MethodSwitch(methods: List[Method]) extends Event
  def apply(switch: Map[Method, Remote], default: Remote)(using publish: Event => IO[Unit]): Remote =
    new Switch(switch, default, publish)
