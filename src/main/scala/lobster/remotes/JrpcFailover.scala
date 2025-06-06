package lobster.remotes

import _root_.scribe.cats.io.*
import cats.data.NonEmptyList
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.Channel
import lobster.*

class JrpcFailover(primary: Remote, secondary: Remote, isError: WireResponse => Boolean) extends Remote:

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    primary.apply(req).flatMap {
      case response if response.statusCode == 200 =>
        OptionT.liftF(IO.ref(response.backendNames)).flatMap { names =>
          val body = Stream.eval(Channel.bounded[IO, WireRequest](1)).flatMap { errors =>

            // The dispatch stream will send the errors to the channel
            // and keep the successes
            val dispatch = response.body.evalFilter { res =>
              if isError(res) then errors.send(req.byID(res.id)).as(false)
              else true.pure[IO]
            }

            // The failover stream will read the errors from the channel,
            // collects them into a Nel and send them to the secondary remote
            // Batching behaviour could be optimized
            val failover =
              for
                batch <- errors.stream.map(NonEmptyList.one).reduceSemigroup
                _     <- Stream.eval(info("Using JRPC Failover"))
                http  <- Stream.eval(secondary(req.copy(body = Bag.multiple(batch))).value).unNone
                _     <- Stream.eval(names.update(_ | http.backendNames))
                resp  <- http.body
              yield resp

            dispatch.onFinalize(errors.close.void) merge failover
          }

          OptionT.liftF(names.get).map { backendNames =>
            HttpResponse(
              backendNames,
              response.statusCode,
              body
            )
          }
        }
      case r => r.pure
    }

  override def healthCheck: IO[Boolean] =
    (primary.healthCheck, secondary.healthCheck)
      .mapN((first, second) => second || (first && second))
