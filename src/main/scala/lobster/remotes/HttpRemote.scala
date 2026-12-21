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
    httpTtfb: Histogram[IO, Long] = Histogram.noop[IO, Long],
    retries: Int = HttpRemote.defaultRetries
) extends Remote {
  val base: Request[IO] = Request[IO](method = Method.POST, uri = uri)

  private val jsonRpcV1Prefix: Chunk[Byte] = Chunk.array("{\"jsonrpc\":\"2.0\",".getBytes("UTF-8"))
  private val jsonRpcV1Shift: Int          = jsonRpcV1Prefix.size - 1

  private def patchJsonRpcV1Prefix(chunk: Chunk[Byte]): Chunk[Byte] =
    if chunk.isEmpty then chunk else jsonRpcV1Prefix ++ chunk.drop(1)

  private def shiftFound(ctx: IDContext.Found): IDContext.Found =
    ctx.copy(from = ctx.from + jsonRpcV1Shift, to = ctx.to + jsonRpcV1Shift)

  private def shiftFinal(id: IDContext.Final): IDContext.Final = id match
    case f: IDContext.Found => shiftFound(f)
    case IDContext.Absent   => IDContext.Absent

  private def shiftId(id: IDContext): IDContext = id match
    case f: IDContext.Found => shiftFound(f)
    case other              => other

  private val originMetaBytes: Option[Chunk[Byte]] =
    Option.when(exposeMetadata)(
      Chunk.array(s""", "__metadata": {"__lobster_origin": "$name"}""".getBytes("UTF-8"))
    )

  private val injectOriginMetadata: Pipe[IO, ResponseFrame, ResponseFrame] =
    originMetaBytes match
      case None       => identity
      case Some(meta) =>
        _.map:
          case bodyEnd: ResponseFrame.BodyEnd => bodyEnd.copy(metadata = Some(meta))
          case frame                          => frame

  private def applyJsonRPCVersionPatch: Pipe[IO, ResponseFrame, ResponseFrame] =
    version match
      case Version.V1 =>
        _.map:
          case ResponseFrame.Header(chunk, id) =>
            ResponseFrame.Header(patchJsonRpcV1Prefix(chunk), shiftId(id))
          case ResponseFrame.Body(chunk, id) =>
            ResponseFrame.Body(chunk, shiftId(id))
          case e @ ResponseFrame.ErrorHeader(chunk, err)
              if err.source == ErrorSource.Node || err.source == ErrorSource.EmptyResult =>
            e.copy(chunk = patchJsonRpcV1Prefix(chunk))
          case end: ResponseFrame.BodyEnd =>
            end.copy(id = shiftFinal(end.id))
          case end @ ResponseFrame.ErrorBodyEnd(_, _, err)
              if err.source == ErrorSource.Node || err.source == ErrorSource.EmptyResult =>
            end.copy(id = shiftFinal(end.id))
          case frame => frame
      case Version.V2 => identity

  private def makeError(status: Status, req: HttpRequest, message: String, data: Json, source: ErrorSource) =
    val error = JrpcErrors.internalError(message, data.some)
    HttpResponse(
      status,
      Stream.emits(req.body.toList).map(r => ResponseFrame.errorResponse(r.id, error, source))
    )

  // Bracket-safe: release is bound to the fs2 scope (via `Stream.resource` in `call`), so it runs on
  // every exit incl. cancellation — unlike manual allocation, whose release was lost on a
  // mid-stream client disconnect, leaking the pool permit until the keypool exhausted (:8082 wedge).
  // Bounded retry on connection failures (`handleErrorWith`); a failed acquire holds no connection.
  private val rawJsonEncoder: EntityEncoder[IO, scodec.bits.ByteVector] =
    EntityEncoder.byteVectorEncoder[IO].withContentType(org.http4s.headers.`Content-Type`(MediaType.application.json))

  private def acquire(req: HttpRequest, retries: Int): Resource[IO, Response[IO]] =
    val request = req.body match
      case WireBody.Raw(_, bytes) => base.withEntity(bytes)(using rawJsonEncoder)
      case WireBody.Built(parsed) => base.withEntity(parsed.asJson)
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
            warn(
              StructuredLog(
                s"[remote $uri] ${e.getClass}: ${e.getMessage} (retries left: $retries)",
                req.userAgent.logFields
              )
            ).andWait(50.millis)
          ) *> acquire(req, retries - 1)
        else Resource.raiseError[IO, Response[IO], Throwable](e)
      }

  private def logUpstreamError(req: HttpRequest, status: Status): IO[Unit] =
    IO.whenA(status.code >= 400) {
      val methods = req.body.values.map(_.method.value).toList.mkString(",")
      warn(
        StructuredLog(
          s"[${req.body.fingerprint}] [!] $name returned ${status.code} (batchSize=${req.body.values.size}, methods=$methods)",
          req.userAgent.logFields
        )
      )
    }

  def call(req: HttpRequest, retries: Int): Stream[IO, ResponseFrame] =
    Stream
      .resource(acquire(req, retries))
      .flatMap { response =>
        val decoded = response.body.through(decode).through(applyJsonRPCVersionPatch).through(injectOriginMetadata)
        if response.status.isSuccess then decoded
        else
          val httpSource = ErrorSource.UpstreamHttp(response.status.code, response.status.reason)
          // Retag decoded JSON-RPC errors on non-2xx responses with UpstreamHttp so downstream
          // routing/outlier-detection sees the HTTP failure status (while preserving the JSON-RPC
          // error code on ErrorContext for `jrpcErrorCodes` matching).
          val taggedDecoded = decoded.map:
            case f: ResponseFrame.ErrorHeader  => f.copy(error = f.error.copy(source = httpSource))
            case f: ResponseFrame.ErrorBody    => f.copy(error = f.error.copy(source = httpSource))
            case f: ResponseFrame.ErrorBodyEnd => f.copy(error = f.error.copy(source = httpSource))
            case other                         => other
          val fallback = makeError(
            response.status,
            req,
            s"Upstream returned ${response.status.code}",
            Json.fromString(response.status.reason),
            httpSource
          ).body
          // Same rule as below: only the ids not answered yet, and an error inside an object goes on.
          taggedDecoded
            .through(streams.recoverBetweenObjects((_, answered) => fallback.filter(isPending(answered))))
            .pull
            .uncons
            .flatMap {
              case Some((chunk, tail)) => Pull.output(chunk) >> tail.pull.echo
              case None                => fallback.pull.echo
            }
            .stream
      }
      // Only the ids not answered yet get an error. An error inside a response object goes on.
      .through(streams.recoverBetweenObjects { (e, answered) =>
        val (log, failed) = e match
          case NonFatal(e) =>
            (
              error(
                StructuredLog(
                  s"[remote $uri] ${e.getClass}: ${e.getMessage} (retries exhausted)",
                  req.userAgent.logFields
                )
              ),
              makeError(
                Status.InternalServerError,
                req,
                "Lobster upstream call failed",
                e.toString.asJson,
                ErrorSource.Transport(e.toString)
              )
            )
          case fatal =>
            (
              error(s"[remote $uri] Unrecoverable error", fatal),
              makeError(
                Status.InternalServerError,
                req,
                "Lobster internal error",
                fatal.toString.asJson,
                ErrorSource.Lobster(fatal.toString)
              )
            )
        Stream.exec(log) ++ failed.body.filter(isPending(answered))
      })

  private def isPending(answered: Set[RequestID])(frame: ResponseFrame): Boolean = frame match
    case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, _) => !answered.contains(ctx.value)
    case _                                                      => true

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val httpReq = HttpRequest(uri.renderString, req.body, req.metadata, req.userAgent)
    call(httpReq, retries)

  override def healthCheck: Check = check
}

object HttpRemote:

  val defaultRetries: Int = 2

  def of(
      client: Client[IO],
      uri: Uri,
      check: Check,
      version: Version,
      meter: Meter[IO],
      name: String,
      exposeMetadata: Boolean = false,
      retries: Int = defaultRetries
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
      .map(ttfb => new HttpRemote(client, uri, check, version, name, exposeMetadata, ttfb, retries))
