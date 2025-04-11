package lobster.remotes

import cats.data.NonEmptyList
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import lobster.*
import lobster.events.Event
import lobster.remotes.JrpcFailover.UsingJrpcFailover

class JrpcFailover(primary: Remote, secondary: Remote, isError: JrpcResponse => Boolean, publish: Event => IO[Unit])
    extends Remote:

  // streaming implenentation could be simplified when we inclde the jrpc request id in the response
  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    primary.apply(req).flatMap {
      case response if response.statusCode == 200 =>
        OptionT.liftF(response.body.compile.toVector).flatMap { values =>
          val (successes, failures) = values.partition(isError)

          NonEmptyList.fromList(failures.toList) match
            case Some(failures) =>
              val requestByID = req.body.toList.map(req => req.id -> req).toMap
              val failover    = Bag.Multiple(failures.map(res => requestByID(res.id)))

              OptionT.liftF(publish(UsingJrpcFailover)) *>
                secondary(req.copy(body = failover)).flatMap {
                  case recovered if recovered.statusCode == 200 =>
                    response
                      .copy(body = fs2.Stream.emits(successes) ++ recovered.body)
                      .pure
                  case r => r.pure
                }
            case None =>
              response.pure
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
