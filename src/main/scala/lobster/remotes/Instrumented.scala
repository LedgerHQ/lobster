// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.*
import cats.syntax.apply.*
import lobster.response.ResponseStream.Completion
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.Meter
import scribe.cats.io.*

enum Layer:
  case Frontend, Backend, Store

  def value: String = this match
    case Frontend => "frontend"
    case Backend  => "backend"
    case Store    => "store"

case class Instrumented(name: String, layer: Layer, instruments: Instruments, downstream: Remote) extends Remote {
  private def methodAttribute(req: RPCRequest, id: RequestID): Attribute[String] =
    Attribute("method", req.byID.get(id).fold("unknown")(_.method.value))

  private val recordIncoming: RPCRequest => IO[Unit] =
    val attrs = Attributes(Attribute("remote.name", name), Attribute("layer", layer.value))
    req => instruments.incomingRequestCount.inc(attrs + req.userAgent.attribute)

  private val recordBatch: Resource[IO, Unit] =
    instruments.recordBatch(Attribute("remote.name", name), Attribute("layer", layer.value))

  private val recordSuccess: (RPCRequest, RequestID, Long) => IO[Unit] =
    val base    = Attributes(Attribute("remote.name", name), Attribute("layer", layer.value))
    val success = base + Instrumented.successTrue
    layer match
      case Layer.Frontend =>
        (req, id, bytes) =>
          val methodAttr = methodAttribute(req, id)
          instruments.requestCount.inc(success + methodAttr) *>
            instruments.responseBytes.record(bytes, base + methodAttr)
      case Layer.Backend | Layer.Store =>
        (req, id, _) => instruments.requestCount.inc(success + methodAttribute(req, id))

  private val recordError: (RPCRequest, RequestID) => IO[Unit] =
    val attrs = Attributes(Attribute("remote.name", name), Attribute("layer", layer.value), Instrumented.successFalse)
    (req, id) => instruments.requestCount.inc(attrs + methodAttribute(req, id))

  def apply(req: RPCRequest): ResponseStream =
    (Resource.eval(recordIncoming(req)) *> recordBatch).respond { _ =>
      downstream(req).observeCompleted {
        case Completion.Success(ctx: IDContext.Found, bytes) => recordSuccess(req, ctx.value, bytes)
        case Completion.Success(IDContext.Absent, _)         => IO.unit
        case Completion.Failure(ctx: IDContext.Found, ErrorContext(ErrorSource.EmptyResult, _, _))
            if layer == Layer.Store =>
          recordSuccess(req, ctx.value, 0L)
        case Completion.Failure(ctx: IDContext.Found, _) => recordError(req, ctx.value)
        case Completion.Failure(IDContext.Absent, _)     => recordError(req, RequestID.Num(0))
      }
    }

  override def healthCheck: Check = downstream.healthCheck

  override def dependencies: Map[String, Remote] = Map("instrumented" -> downstream)
}

object Instrumented {
  private val successTrue  = Attribute("success", true)
  private val successFalse = Attribute("success", false)

  def init(meter: Meter[IO], name: String, layer: Layer, remote: Remote): Resource[IO, Remote] =
    for
      instruments <- Resource.eval(Instruments.init(meter))
      instr     = Instrumented(name, layer, instruments, remote)
      nameAttr  = Attribute("remote.name", name)
      layerAttr = Attribute("layer", layer.value)
      _ <- remote.healthCheck.discrete
        .evalMap(instruments.recordHealth(_, nameAttr, layerAttr))
        .compile
        .drain
        .handleErrorWith(err => error(s"[$name] health signal stream terminated unexpectedly: ${err.getMessage}", err))
        .background
    yield instr

}
