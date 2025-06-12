package lobster.remotes

import _root_.scribe.cats.io.*
import cats.data.NonEmptyList
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import lobster.*

class JrpcFailover(primary: Remote, secondary: Remote, isError: WireResponse => Boolean) extends Remote:

  private def errorLog(size: Int): String =
    s"JRPC Failover: $size errors found, dispatching to secondary remote"

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    primary(req).flatMap {
      case response if response.statusCode == 200 =>
        OptionT.liftF(response.body.compile.toList).flatMap { batch =>
          val (errors, successes) = batch.partition(isError)

          NonEmptyList.fromList(errors) match
            case None => response.copy(body = Stream.emits(successes)).pure
            case Some(errors) =>
              for
                _        <- OptionT.liftF(info(errorLog(errors.size)))
                failover <- secondary(req.copy(body = Bag.multiple(errors.map(res => req.byID(res.id)))))
              yield response.copy(
                backendNames = response.backendNames | failover.backendNames,
                body = Stream.emits(successes) ++ failover.body
              )
        }
      case r => r.pure
    }

  override def healthCheck: IO[Boolean] =
    (primary.healthCheck, secondary.healthCheck)
      .mapN((first, second) => second || (first && second))
