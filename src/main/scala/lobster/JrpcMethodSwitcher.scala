package lobster
import cats.effect.IO

class JrpcMethodSwitcher(switch: Map[Method, Remote], default: Remote) extends Remote:
  override def apply(req: HttpRequest): IO[HttpResponse] =
    switch.getOrElse(req.body.method, default)(req)
