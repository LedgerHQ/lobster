package lobster
import cats.effect.IO
import lobster.JrpcMethodSwitcher.MethodSwitch
import lobster.events.*

class JrpcMethodSwitcher(switch: Map[Method, Remote], default: Remote, publish: Event => IO[Unit]) extends Remote:
  override def apply(req: HttpRequest): IO[HttpResponse] =
    val method = req.body.method
    IO.whenA(switch.contains(method))(publish(MethodSwitch(method))) *>
      switch.getOrElse(method, default)(req)

object JrpcMethodSwitcher:
  case class MethodSwitch(method: Method) extends Event
  def apply(switch: Map[Method, Remote], default: Remote)(using
      publish: Event => IO[Unit] = EventBus.noopPublish
  ): Remote = new JrpcMethodSwitcher(switch, default, publish)
