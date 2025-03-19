package lobster

import cats.effect.IO
import cats.syntax.all.*
import lobster.JrpcFailover.UsingJrpcFailover
import lobster.events.Event

class JrpcFailover(primary: Remote, secondary: Remote, isError: JrpcResponse => Boolean, publish: Event => IO[Unit])
    extends Remote:
  override def apply(req: HttpRequest): IO[Response] =
    primary.apply(req).flatMap { response =>
      response match
        case HttpResponse(200, jrpcResponses) =>
          jrpcResponses match
            case jrpc: JrpcResponse if isError(jrpc) => publish(UsingJrpcFailover) *> secondary.apply(req)
            case jrpc: JrpcResponse                  => response.pure[IO]
            case batch: BatchedJrpcResponse =>
              val (inError, oks) = batch.zipWithIndex.partitionMap {
                case (r, idx) if isError(r) => Left(idx)
                case (r, idx)               => Right((idx, r))
              }
              if inError.isEmpty then response.pure[IO]
              else
                val failedRequests =
                  req.copy(body = inError.map(req.body.asInstanceOf[BatchedJrpcRequest](_))) // TODO asInstanceOf
                publish(UsingJrpcFailover) *> secondary.apply(failedRequests).map {
                  case HttpResponse(200, body) =>
                    val secondaryResponses = inError.zip(body.asInstanceOf[BatchedJrpcResponse]) // TODO asInstanceOf
                    Response.ok((oks ++ secondaryResponses).sortBy(_._1).map(_._2))
                  case _ => response
                }
        case r => r.pure[IO]
    }

  override def healthCheck: IO[Boolean] = primary.healthCheck

object JrpcFailover:
  case object UsingJrpcFailover extends Event
  def apply(primary: Remote, secondary: Remote, isError: JrpcResponse => Boolean)(using
      publish: Event => IO[Unit]
  ): Remote =
    new JrpcFailover(primary, secondary, isError, publish)
