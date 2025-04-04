package lobster.remotes

import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.events.Event
import lobster.remotes.JrpcFailover.UsingJrpcFailover

class JrpcFailover(primary: Remote, secondary: Remote, isError: JrpcResponse => Boolean, publish: Event => IO[Unit])
    extends Remote:
  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    primary.apply(req).flatMap { response =>
      response match
        case HttpResponse(200, jrpcResponses) =>
          jrpcResponses match
            case jrpc: JrpcResponse if isError(jrpc) =>
              OptionT.liftF(publish(UsingJrpcFailover)) *> secondary.apply(req)
            case jrpc: JrpcResponse => response.pure
            case batch: BatchedJrpcResponse =>
              val (inError, oks) = batch.zipWithIndex.partitionMap {
                case (r, idx) if isError(r) => Left(idx)
                case (r, idx)               => Right((idx, r))
              }
              if inError.isEmpty then response.pure
              else
                val failedRequests =
                  req.copy(body = inError.map(req.body.customMapList(identity)(_)))
                OptionT.liftF(publish(UsingJrpcFailover)) *> secondary.apply(failedRequests).map {
                  case HttpResponse(200, body) =>
                    val secondaryResponses = inError.zip(body.toList)
                    HttpResponse(200, (oks ++ secondaryResponses).sortBy(_._1).map(_._2))
                  case _ => response
                }
        case r => r.pure
    }

  override def healthCheck: IO[Boolean] = primary.healthCheck

object JrpcFailover:
  case object UsingJrpcFailover extends Event
  def apply(primary: Remote, secondary: Remote, isError: JrpcResponse => Boolean)(using
      publish: Event => IO[Unit]
  ): Remote =
    new JrpcFailover(primary, secondary, isError, publish)
