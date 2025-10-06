package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import fs2.Stream

class Failover(primary: Remote, secondary: Remote, isError: WireResponse => Boolean) extends Remote:

  private def errorLog(size: Int): String =
    s"JRPC Failover: $size errors found, dispatching to secondary remote"

  override def apply(req: HttpRequest): Resource[IO, RouteResult] =
    primary(req).flatMap {
      case RouteResult.Found(response) if response.status.isSuccess =>
        response.body.items.compile.resource.toList.flatMap { batch =>
          val (errors, successes) = batch.partition(isError)

          NonEmptyList.fromList(errors) match
            case None =>
              RouteResult.Found(response.copy(body = ResponseBody.Items(req.body.shape, Stream.emits(successes)))).pure
            case Some(errors) =>
              info(errorLog(errors.size)).toResource.flatMap: _ =>
                val batch = RequestBody.multiple(errors.map(res => req.byID(res.id)))

                val failoverReq = req.copy(body = batch)

                val failovers = Stream
                  .resource(secondary(failoverReq))
                  .flatMap:
                    case RouteResult.Found(resp) => resp.body.items
                    case RouteResult.NotFound    => Stream.empty

                val modified = response.copy(
                  body = ResponseBody.Items(req.body.shape, Stream.emits(successes) ++ failovers)
                )

                RouteResult.Found(modified).pure
        }
      case r => r.pure
    }

  override def healthCheck: IO[Boolean] =
    (primary.healthCheck, secondary.healthCheck)
      .mapN((first, second) => first && second)
