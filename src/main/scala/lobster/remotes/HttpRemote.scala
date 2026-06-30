// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import lobster.circe.given
import lobster.streams.decode
import org.http4s.*
import org.http4s.circe.*
import org.http4s.client.Client
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Histogram
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*
import scala.util.control.NonFatal

class HttpRemote(
    client: Client[IO],
    uri: Uri,
    check: Check,
    version: Version,
    name: String,
    httpTtfb: Histogram[IO, Long] = Histogram.noop[IO, Long]
) extends Remote {
  val base: Request[IO] = Request[IO](method = Method.POST, uri = uri)

  private def patchJsonRpcV1Prefix(chunk: Chunk[Byte]): Chunk[Byte] =
    if chunk.isEmpty then chunk else Chunk.array("{\"jsonrpc\":\"2.0\",".getBytes("UTF-8")) ++ chunk.drop(1)

  private def applyJsonRPCVersionPatch: Pipe[IO, ResponseFrame, ResponseFrame] =
    version match
      case Version.V1 =>
        _.map:
          case ResponseFrame.Header(chunk)        => ResponseFrame.Header(patchJsonRpcV1Prefix(chunk))
          case ResponseFrame.Error(id, raw, None) => ResponseFrame.Error(id, patchJsonRpcV1Prefix(raw))
          case frame: ResponseFrame.Error         => frame
          case frame                              => frame
      case Version.V2 => identity

  private def makeError(status: Status, req: HttpRequest, message: String, data: Json) =
    val error = JrpcErrors.internalError(message, data.some)
    HttpResponse(
      status,
      Stream.emits(req.body.toList).map(r => ResponseFrame.lobsterErrorResponse(r.id, error))
    )

  private def callWithInstruments(req: HttpRequest)(
      f: Request[IO] => IO[(Response[IO], IO[Unit])]
  ): IO[(Response[IO], IO[Unit])] =
    val request    = base.withEntity(req.body.asJson)
    val nameAttr   = Attribute("remote.name", name)
    val methodAttr = Attribute(
      "method",
      req.body.shape match
        case Shape.Single   => req.body.values.head.method.value
        case Shape.Multiple => "batch"
    )
    for
      t0                  <- IO.monotonic
      (response, release) <- f(request)
      t1                  <- IO.monotonic
      _                   <- httpTtfb.record((t1 - t0).toMillis, nameAttr, methodAttr)
    yield (response, release)

  private def logUpstreamError(req: HttpRequest, status: Status): IO[Unit] =
    IO.whenA(status.code >= 400) {
      val methods = req.body.values.map(_.method.value).toList.mkString(",")
      warn(
        s"[${req.body.fingerprint}] [!] $name returned ${status.code} (batchSize=${req.body.values.size}, methods=$methods)"
      )
    }

  def call(req: HttpRequest, retries: Int): IO[HttpResponse] =
    callWithInstruments(req)(client.run(_).allocated)
      .flatTap((response, _) => logUpstreamError(req, response.status))
      .map { (response, release) =>
        val decoded = response.body.through(decode).through(applyJsonRPCVersionPatch)
        if response.status.isSuccess then HttpResponse(response.status, decoded.onFinalize(release))
        else
          val fallback = makeError(
            response.status,
            req,
            s"Upstream returned ${response.status.code}",
            Json.fromString(response.status.reason)
          ).body
          val rpcs = decoded
            .handleErrorWith(_ => fallback)
            .pull
            .uncons
            .flatMap {
              case Some((chunk, tail)) => Pull.output(chunk) >> tail.pull.echo
              case None                => fallback.pull.echo
            }
            .stream
            .onFinalize(release)
          HttpResponse(response.status, rpcs)
      }
      .handleErrorWith:
        case NonFatal(e) =>
          def msg = s"[remote $uri] ${e.getClass}: ${e.getMessage} (retries left: $retries)"
          if retries > 0
          then warn(msg).andWait(50.millis) *> call(req, retries - 1)
          else
            error(msg)
              .as(makeError(Status.InternalServerError, req, "Lobster upstream call failed", e.toString.asJson))
        case fatal: Throwable =>
          error(s"[remote $uri] Unrecoverable error", fatal)
            .as(makeError(Status.InternalServerError, req, "Lobster internal error", fatal.toString.asJson))

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val httpReq = HttpRequest(uri.renderString, req.body, req.metadata)
    Stream.eval(call(httpReq, retries = 5)).flatMap(_.body)

  override def healthCheck: Check = check
}

object HttpRemote:
  def of(
      client: Client[IO],
      uri: Uri,
      check: Check,
      version: Version,
      meter: Meter[IO],
      name: String
  ): Resource[IO, HttpRemote] =
    Resource
      .eval(
        meter
          .histogram[Long]("lobster_remote_http_ttfb")
          .withDescription(
            "Time from request dispatch to HTTP response headers received (includes pool wait, TCP, server processing)"
          )
          .withUnit("ms")
          .create
      )
      .map(ttfb => new HttpRemote(client, uri, check, version, name, ttfb))
