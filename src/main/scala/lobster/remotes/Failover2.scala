package lobster
package remotes

import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import scribe.cats.io.*

class Failover2(primary: Remote, secondary: Remote, isError: WireResponse => Boolean) extends Remote:

  private def errorLog(size: Int): String =
    s"JRPC Failover: $size errors found, dispatching to secondary remote"

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    primary(req).map { response =>
      if response.status.isSuccess then
        val body = response.body
          .groupAdjacentBy(isError)
          .map {
            case (false, chunk) =>
              Stream.chunk(chunk)
            case (true, chunk) =>
              val retries = chunk.map(res => req.byID(res.id))
              Stream.eval(info(errorLog(retries.size))) >>
                Stream.eval(secondary(req.copy(body = RequestBody.fromChunk(retries))).value).unNone.flatMap(_.body)
          }
          .parJoinUnbounded

        response.copy(body = body)
      else response
    }

  override def healthCheck: IO[Boolean] =
    (primary.healthCheck, secondary.healthCheck)
      .mapN((first, second) => first && second)
