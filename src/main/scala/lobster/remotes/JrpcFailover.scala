package lobster.remotes

import cats.data.Ior
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.events.Event
import lobster.remotes.JrpcFailover.UsingJrpcFailover

class JrpcFailover(primary: Remote, secondary: Remote, isError: JrpcResponse => Boolean, publish: Event => IO[Unit])
    extends Remote:

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    primary.apply(req).flatMap {
      case response if response.statusCode == 200 =>
        // right contains items that validates the predicate so they are errors
        response.body.partition(isError) match
          case Ior.Right(failures) => OptionT.liftF(publish(UsingJrpcFailover)) *> secondary.apply(req)
          case Ior.Left(successes) => response.pure
          case Ior.Both(successes, failures) =>
            val requestByID    = req.body.toList.map(req => req.id -> req).toMap
            val failedRequests = failures.map(res => requestByID(res.id))

            secondary(req.copy(body = failedRequests)).flatMap {
              case recovered if recovered.statusCode == 200 =>
                response.copy(body = Bag.concat(successes, recovered.body)).pure
              case r => r.pure
            }
      case r => r.pure
    }

  override def healthCheck: IO[Boolean] =
    (primary.healthCheck, secondary.healthCheck)
      .mapN((first, second) => second || (first && second))

object JrpcFailover:
  case object UsingJrpcFailover extends Event
  def apply(primary: Remote, secondary: Remote, isError: JrpcResponse => Boolean)(using
      publish: Event => IO[Unit]
  ): Remote =
    new JrpcFailover(primary, secondary, isError, publish)
