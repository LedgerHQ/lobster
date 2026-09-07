// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import _root_.scribe.cats.io.*
import cats.effect.IO
import cats.effect.Resource
import cats.effect.syntax.all.*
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
    exposeMetadata: Boolean = false,
    httpTtfb: Histogram[IO, Long] = Histogram.noop[IO, Long]
) extends Remote {
  val base: Request[IO] = Request[IO](method = Method.POST, uri = uri)

  private def patchJsonRpcV1Prefix(chunk: Chunk[Byte]): Chunk[Byte] =
    if chunk.isEmpty then chunk else Chunk.array("{\"jsonrpc\":\"2.0\",".getBytes("UTF-8")) ++ chunk.drop(1)

  private val originMetaBytes: Option[Chunk[Byte]] =
    Option.when(exposeMetadata)(
      Chunk.array(s""", "__metadata": {"__lobster_origin": "$name"}""".getBytes("UTF-8"))
    )

  private val injectOriginMetadata: Pipe[IO, ResponseFrame, ResponseFrame] =
    originMetaBytes match
      case None => identity
      case Some(meta) =>
        // When the full JSON object fits in a single upstream chunk the scanner emits
        // `Header(full_json_ending_with_})` followed by `BodyEnd(Chunk.empty)`.
        // In that case `wireBytes` cannot strip `}` from an empty BodyEnd, so we instead
        // inject the metadata directly into the Header bytes and leave the BodyEnd as-is.
        // For multi-chunk responses BodyEnd carries the closing `}` and the normal copy
        // path below is used.
        val closingBrace = Chunk.array("}".getBytes("UTF-8"))
        def go(
            s: Stream[IO, ResponseFrame],
            bufferedHeader: Option[ResponseFrame.Header]
        ): Pull[IO, ResponseFrame, Unit] =
          s.pull.uncons1.flatMap {
            case Some((frame, rest)) =>
              frame match
                case h: ResponseFrame.Header =>
                  bufferedHeader.fold[Pull[IO, ResponseFrame, Unit]](Pull.done)(Pull.output1) >>
                    go(rest, Some(h))
                case bodyEnd: ResponseFrame.BodyEnd =>
                  bufferedHeader match
                    case Some(h) if bodyEnd.chunk.isEmpty =>
                      // Small response: full object (including `}`) is in the Header.
                      Pull.output1[IO, ResponseFrame](
                        ResponseFrame.Header(h.chunk.dropRight(1) ++ meta ++ closingBrace)
                      ) >> Pull.output1(bodyEnd) >> go(rest, None)
                    case _ =>
                      bufferedHeader.fold[Pull[IO, ResponseFrame, Unit]](Pull.done)(Pull.output1) >>
                        Pull.output1(bodyEnd.copy(metadata = Some(meta))) >>
                        go(rest, None)
                case other =>
                  bufferedHeader.fold[Pull[IO, ResponseFrame, Unit]](Pull.done)(Pull.output1) >>
                    Pull.output1(other) >>
                    go(rest, None)
            case None =>
              bufferedHeader.fold[Pull[IO, ResponseFrame, Unit]](Pull.done)(Pull.output1)
          }
        s => go(s, None).stream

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

  // Bracket-safe: release is bound to the fs2 scope (via `Stream.resource` in `call`), so it runs on
  // every exit incl. cancellation — unlike `client.run(_).allocated`, whose release was lost on a
  // mid-stream client disconnect, leaking the pool permit until the keypool exhausted (:8082 wedge).
  // Bounded retry on connection failures (`handleErrorWith`); a failed acquire holds no connection.
  private def acquire(req: HttpRequest, retries: Int): Resource[IO, Response[IO]] =
    val request    = base.withEntity(req.body.asJson)
    val nameAttr   = Attribute("remote.name", name)
    val methodAttr = Attribute(
      "method",
      req.body.shape match
        case Shape.Single   => req.body.values.head.method.value
        case Shape.Multiple => "batch"
    )
    client
      .run(request)
      .timed
      .evalTap { case (ttfb, response) =>
        httpTtfb.record(ttfb.toMillis, nameAttr, methodAttr) *> logUpstreamError(req, response.status)
      }
      .map(_._2)
      .handleErrorWith { e =>
        if retries > 0 then
          Resource.eval(
            warn(s"[remote $uri] ${e.getClass}: ${e.getMessage} (retries left: $retries)").andWait(50.millis)
          ) *> acquire(req, retries - 1)
        else Resource.raiseError[IO, Response[IO], Throwable](e)
      }

  private def logUpstreamError(req: HttpRequest, status: Status): IO[Unit] =
    IO.whenA(status.code >= 400) {
      val methods = req.body.values.map(_.method.value).toList.mkString(",")
      warn(
        s"[${req.body.fingerprint}] [!] $name returned ${status.code} (batchSize=${req.body.values.size}, methods=$methods)"
      )
    }

  def call(req: HttpRequest, retries: Int): Stream[IO, ResponseFrame] =
    Stream
      .resource(acquire(req, retries))
      .flatMap { response =>
        val decoded = response.body.through(decode).through(applyJsonRPCVersionPatch).through(injectOriginMetadata)
        if response.status.isSuccess then decoded
        else
          val fallback = makeError(
            response.status,
            req,
            s"Upstream returned ${response.status.code}",
            Json.fromString(response.status.reason)
          ).body
          decoded
            .handleErrorWith(_ => fallback)
            .pull
            .uncons
            .flatMap {
              case Some((chunk, tail)) => Pull.output(chunk) >> tail.pull.echo
              case None                => fallback.pull.echo
            }
            .stream
      }
      .handleErrorWith {
        case NonFatal(e) =>
          Stream.exec(error(s"[remote $uri] ${e.getClass}: ${e.getMessage} (retries exhausted)")) ++
            makeError(Status.InternalServerError, req, "Lobster upstream call failed", e.toString.asJson).body
        case fatal =>
          Stream.exec(error(s"[remote $uri] Unrecoverable error", fatal)) ++
            makeError(Status.InternalServerError, req, "Lobster internal error", fatal.toString.asJson).body
      }

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val httpReq = HttpRequest(uri.renderString, req.body, req.metadata)
    call(httpReq, retries = 5)

  override def healthCheck: Check = check
}

object HttpRemote:

  def of(
      client: Client[IO],
      uri: Uri,
      check: Check,
      version: Version,
      meter: Meter[IO],
      name: String,
      exposeMetadata: Boolean = false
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
      .map(ttfb => new HttpRemote(client, uri, check, version, name, exposeMetadata, ttfb))
