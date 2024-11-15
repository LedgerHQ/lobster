package lobster

import cats.data.WriterT
import cats.effect.IO
import cats.syntax.all.*
import lobster.events.*

class Switch(pred: HttpRequest => WriterT[Option, List[Event], Remote])(using publish: Event => IO[Unit])
    extends Remote:
  override def apply(req: HttpRequest): IO[Response] =
    val writer = pred(req)
    val publishEvents = writer.written match
      case None         => IO.unit
      case Some(events) => events.traverse(publish).void
    val applyRemote = writer.value match
      case None         => Error.NoRemoteAvailable.pure[IO]
      case Some(remote) => remote(req)
    publishEvents *> applyRemote

// TODO generaliser avec une Map
object Switch:
  def queryParam(param: (String, String), whenMatch: Remote, otherwise: Remote): Remote =
    def predicate(req: HttpRequest): Remote = if req.queryParams.exists(_ == param) then whenMatch else otherwise
    Switch(predicate.andThen(remote => WriterT.liftF(Some(remote))))(using EventBus.noopPublish)

  case class MethodSwitch(methods: List[Method]) extends Event
  def method(switch: Map[Method, Remote], default: Remote)(using publish: Event => IO[Unit]): Remote =
    def predicate(req: HttpRequest): WriterT[Option, List[Event], Remote] =
      val methods = req.body.map(_.method).distinct
      methods.map(switch.getOrElse(_, default)).distinct match
        case Nil                                => WriterT.valueT(None)
        case remote :: Nil if remote != default => WriterT.put(remote)(MethodSwitch(methods).pure)
        case _                                  => default.pure
    Switch(predicate)
