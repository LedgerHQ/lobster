package lobster
import cats.effect.IO
import lobster.Switch.MethodSwitch
import lobster.events.*

class Switch(switch: Map[Method, Remote], default: Remote, publish: Event => IO[Unit]) extends Remote:
  override def apply(req: HttpRequest): IO[HttpResponse] =
    val method = req.body.method
    IO.whenA(switch.contains(method))(publish(MethodSwitch(method))) *>
      switch.getOrElse(method, default)(req)

object Switch:
  case class MethodSwitch(method: Method) extends Event
  def apply(switch: Map[Method, Remote], default: Remote)(using publish: Event => IO[Unit]): Remote =
    new Switch(switch, default, publish)
