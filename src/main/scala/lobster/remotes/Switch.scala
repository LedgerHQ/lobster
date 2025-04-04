package lobster.remotes

import cats.data.OptionT
import cats.data.WriterT
import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.events.*

class Switch(pred: HttpRequest => WriterT[Option, List[Event], JrpcRequest => Remote])(using publish: Event => IO[Unit])
    extends Remote:

  override def healthCheck: IO[Boolean] = true.pure

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    val writer = pred(req)
    val publishEvents = writer.written match
      case None         => IO.unit
      case Some(events) => events.traverse(publish).void
    val applyRemote = OptionT.fromOption[IO](writer.value).flatMap { predicate =>
      req.body match {
        case Bag.Single(jrpc) => predicate(jrpc)(req)
        case Bag.Multiple(jrpcs) =>
          val groups = jrpcs.zipWithIndex
            .groupBy((req, _) => predicate(req))
            .toList
          val returns = groups.traverse { (remote, tuples) =>
            assert(tuples.nonEmpty, "following a group by groups present are not empty")
            val batch = Bag.unsafeMultiple(tuples.map((req, _) => req))
            remote(req.copy(body = batch)).map { response =>
              Option.when(response.statusCode == 200)(response.body)
            }
          }
          returns.map: responses =>
            HttpResponse(200, ???)
      }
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
