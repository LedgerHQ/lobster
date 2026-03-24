// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.data.Chain
import cats.effect.IO
import cats.syntax.all.*
import fs2.Chunk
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

  private def patchJsonRPCV1(response: LazyResponse): LazyResponse =
    response.raw.uncons match
      case None                     => response
      case Some((firstChunk, tail)) =>
        // Remove the bare `{` from the first chunk and prepend the canonical opening
        val rawWithVersion = Chain(
          Chunk.array("{\"jsonrpc\":\"2.0\",".getBytes("UTF-8")),
          firstChunk.drop(1)
        ) ++ tail
        response.copy(raw = rawWithVersion)

  private def applyJsonRPCVersionPatch: LazyResponse => LazyResponse =
    version match
      case Version.V1 => patchJsonRPCV1
      case Version.V2 => identity

  private def makeError(status: Status, req: HttpRequest, data: Json) =
    val error = JrpcError(-32603, "Internal error", data.some)
    HttpResponse(
      status,
      fs2.Stream.emits(req.body.toList).map(r => LazyResponse.errorResponse(r.id, error))
    )

  def call(req: HttpRequest, retries: Int): IO[HttpResponse] =
    val request = base.withEntity(req.body.asJson)

    val run = client.run(request).allocated.map { (response, release) =>
      val rpcs = response.body
        .through(LazyResponse.scan)
        .map(applyJsonRPCVersionPatch)
        .onFinalize(release)
      HttpResponse(response.status, rpcs)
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
          else
            error(msg)
              .as(makeError(Status.InternalServerError, req, e.toString.asJson))
        case fatal: Throwable =>
          error(s"[remote $uri] Unrecoverable error", fatal)
            .as(makeError(Status.InternalServerError, req, fatal.toString.asJson))

  override def apply(req: HttpRequest): IO[RouteResult] =
    call(req, retries = 5).map(RouteResult.Found.apply)

  override def healthCheck: IO[Boolean] = check
}
