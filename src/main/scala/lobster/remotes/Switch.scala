package lobster.remotes

import cats.data.WriterT
import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.events.*

class Switch(pred: HttpRequest => WriterT[Option, List[Event], JrpcRequest => Remote])(using publish: Event => IO[Unit])
    extends Remote:

  override def healthCheck: IO[Boolean] = true.pure

  override def apply(req: HttpRequest): IO[Response] =
    val writer = pred(req)
    val publishEvents = writer.written match
      case None         => IO.unit
      case Some(events) => events.traverse(publish).void
    val applyRemote = writer.value match
      case None => Error.NoRemoteAvailable.pure[IO]
      case Some(jrpcPredicate) =>
        req.body match {
          case jrpc: JrpcRequest => jrpcPredicate(jrpc)(req)
          case jrpcs: BatchedJrpcRequest =>
            val returns = jrpcs.zipWithIndex.swapF
              .groupBy(jrpcWithIndex => jrpcPredicate(jrpcWithIndex._2))
              .toList
              .flatTraverse:
                case (remote, tuples) =>
                  remote(req.copy(body = tuples.map(_._2))).map:
                    case HttpResponse(200, body) =>
                      tuples.map(_._1).zip(body.toList)
                    case r => List.empty
            returns.map: responses =>
              Response.ok(responses.sortBy(_._1).map(_._2))
        }
    publishEvents *> applyRemote

// TODO generaliser avec une Map
object Switch:
  def queryParam(param: (String, String), whenMatch: Remote, otherwise: Remote)(using Event => IO[Unit]): Remote =
    def predicate(req: HttpRequest): Remote = if req.queryParams.exists(_ == param) then whenMatch else otherwise
    Switch(predicate.andThen(remote => WriterT.liftF(Some(_ => remote))))

  case class MethodSwitch(methods: List[Method]) extends Event
  def method(switch: Map[Method, Remote], default: Remote)(using Event => IO[Unit]): Remote =
    def predicate(req: HttpRequest): WriterT[Option, List[Event], JrpcRequest => Remote] =
      req.body match
        case Nil => WriterT.valueT(None)
        case jrpcRequests =>
          val methodToRemote = (method: Method) => switch.getOrElse(method, default)
          val methodSwitchEvents = jrpcRequests
            .customMapList(_.method)
            .distinct
            .groupBy(methodToRemote)
            .toList
            .collect:
              case (remote, methods) if remote != default =>
                MethodSwitch(methods)
          WriterT.put((jrpc: JrpcRequest) => methodToRemote(jrpc.method))(methodSwitchEvents)

    Switch(predicate)
