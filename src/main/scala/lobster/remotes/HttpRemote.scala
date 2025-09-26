package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.data.OptionT
import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given
import lobster.streams.*
import org.http4s.*
import org.http4s.circe.*
import org.http4s.client.Client
import scala.concurrent.duration.*
import scala.util.control.NonFatal

class HttpRemote(client: Client[IO], uri: Uri, check: IO[Boolean], version: Version) extends Remote {
  val base: Request[IO] = Request[IO](method = Method.POST, uri = uri)

  private def makeError(status: Status, req: HttpRequest, data: Json) =
    val error = JrpcError(-32603, "Internal error", data.some)
    HttpResponse(
      status,
      fs2.Stream
        .emits(req.body.toList)
        .map(req => WireResponse(req.id, None, error = error.some))
    )

  private val patchRPCVersion: fs2.Pipe[IO, WireResponse, WireResponse] =
    if version == Version.V1
    then r => r.map(_.copy(jsonrpc = Some("2.0")))
    else identity

  def call(req: HttpRequest, retries: Int): IO[HttpResponse] =
    val request = base.withEntity(req.body.asJson)

    val run = client.run(request).allocated.map { case (response, release) =>
      HttpResponse(
        response.status,
        response.body
          .through(byteStreamToResponseBody(req.body.shape))
          .through(patchRPCVersion)
          .onFinalizeWeak(release)
      )
    }
    run
      .handleErrorWith:
        // here we retry a maximum of 5 times with a small delay for the dust to settle
        // This could be greatly improved using a proper `Retry` remote
        // Also this could be a Client[IO] middleware
        case NonFatal(e) =>
          def msg = s"[remote $uri] ${e.getClass}: ${e.getMessage} (retries left: $retries)"
          if retries > 0
          then warn(msg).andWait(50.millis) *> call(req, retries - 1)
          else error(msg).as(makeError(Status.InternalServerError, req, e.toString.asJson))
        case fatal: Throwable =>
          error(s"[remote $uri] Unrecoverable error", fatal)
            .as(makeError(Status.InternalServerError, req, fatal.toString.asJson))

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    OptionT.liftF(call(req, 5))

  override def healthCheck: IO[Boolean] = check
}
