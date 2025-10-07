package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given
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
      ResponseBody.Items(
        req.body.shape,
        fs2.Stream
          .emits(req.body.toList)
          .map(req => WireResponse(req.id, None, error = error.some))
      )
    )

  private val patchRPCVersion: fs2.Pipe[IO, WireResponse, WireResponse] =
    if version == Version.V1
    then r => r.map(_.copy(jsonrpc = Some("2.0")))
    else identity

  def call(req: HttpRequest, retries: Int): Resource[IO, HttpResponse] =
    val request = base.withEntity(req.body.asJson)

    val run = client.run(request).map { (response) =>
      val tokens = response.body.through(fs2.text.utf8.decode).through(fs2.data.json.tokens)
      HttpResponse(
        response.status,
        ResponseBody.Tokens(req.body.shape, tokens)
        // .through(patchRPCVersion)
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
          then warn(msg).andWait(50.millis).toResource *> call(req, retries - 1)
          else
            error(msg)
              .as(makeError(Status.InternalServerError, req, e.toString.asJson))
              .toResource
        case fatal: Throwable =>
          error(s"[remote $uri] Unrecoverable error", fatal)
            .as(makeError(Status.InternalServerError, req, fatal.toString.asJson))
            .toResource

  override def apply(req: HttpRequest): Resource[IO, RouteResult] =
    call(req, retries = 5).map(RouteResult.Found.apply)

  override def healthCheck: IO[Boolean] = check
}
