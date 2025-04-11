package lobster.remotes

import cats.data.OptionT
import cats.data.WriterT
import cats.effect.IO
import cats.kernel.Order
import cats.syntax.all.*
import lobster.*
import lobster.events.*

class Switch(pred: HttpRequest => WriterT[Option, List[Event], JrpcRequest => Remote])(using publish: Event => IO[Unit])
    extends Remote:

  given Order[Remote] = Order.by(_.hashCode())

  def onRemoteNotFound(batch: Bag[JrpcRequest]): ResponseBody =
    val message = "switch predicate did not found an available remote"
    val error   = JrpcError(-32603, message, None)
    fs2.Stream.emits(batch.toList).map(req => JrpcResponse(req.id, None, Some(error)))

  override def healthCheck: IO[Boolean] = true.pure

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    val writer = pred(req)
    val publishEvents = writer.written match
      case None         => IO.unit
      case Some(events) => events.traverse(publish).void

    val applyRemote = OptionT.fromOption[IO](writer.value).map { predicate =>
      val responses = fs2.Stream
        .emits(req.body.groupBy(predicate).toNel.toList)
        .map { (remote, batch) =>
          val result = remote(req.copy(body = batch)).map(_.body).getOrElse(onRemoteNotFound(batch))
          fs2.Stream.eval(result).flatten
        }
        .parJoinUnbounded

      HttpResponse(200, responses)
    }
    OptionT.liftF(publishEvents) *> applyRemote

// TODO generaliser avec une Map
object Switch:
  def queryParam(param: (String, String), whenMatch: Remote, otherwise: Remote)(using Event => IO[Unit]): Remote =
    def predicate(req: HttpRequest): Remote = if req.queryParams.exists(_ == param) then whenMatch else otherwise
    Switch(predicate.andThen(remote => WriterT.liftF(Some(_ => remote))))

  case class MethodSwitch(methods: List[Method]) extends Event
  def method(switch: Map[Method, Remote], default: Remote)(using Event => IO[Unit]): Remote =
    def predicate(req: HttpRequest): WriterT[Option, List[Event], JrpcRequest => Remote] =
      val methodToRemote = (method: Method) => switch.getOrElse(method, default)
      val methodSwitchEvents = req.body.toList
        .map(_.method)
        .distinct
        .groupBy(methodToRemote)
        .toList
        .collect:
          case (remote, methods) if remote != default =>
            MethodSwitch(methods)
      WriterT.put((jrpc: JrpcRequest) => methodToRemote(jrpc.method))(methodSwitchEvents)

    Switch(predicate)
