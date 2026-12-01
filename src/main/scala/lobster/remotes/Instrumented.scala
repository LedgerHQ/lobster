// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.*
import fs2.Stream
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter
import scribe.cats.io.*

enum Layer:
  case Frontend, Backend

  def value: String = this match
    case Frontend => "frontend"
    case Backend  => "backend"

case class Instrumented(name: String, layer: Layer, instruments: Instruments, downstream: Remote) extends Remote {
  private val nameAttribute  = Attribute("remote.name", name)
  private val layerAttribute = Attribute("layer", layer.value)

  private def methodAttribute(req: RPCRequest, id: RequestID): Attribute[String] =
    Attribute("method", req.byID.get(id).fold("unknown")(_.method.value))

  private def updateMetrics(req: RPCRequest, id: RequestID, errored: Boolean): IO[Unit] =
    val attributes = Vector(
      nameAttribute,
      layerAttribute,
      methodAttribute(req, id),
      Attribute("success", !errored)
    )
    instruments.requestCount.inc(attributes*)

  // `pending` holds the bytes of the response object being read. Frames of one object always
  // arrive together, and `BodyEnd`/`Error` close the object, so the counter resets on both.
  private def onFrame(req: RPCRequest, pending: Ref[IO, Long])(frame: ResponseFrame): IO[Unit] =
    frame match
      case ResponseFrame.BodyEnd(_, Some(ctx), _) =>
        updateMetrics(req, ctx.value, errored = false) *>
          pending
            .getAndSet(0L)
            .flatMap(bytes =>
              IO.whenA(layer == Layer.Frontend)(
                instruments.recordResponseBytes(bytes, nameAttribute, layerAttribute, methodAttribute(req, ctx.value))
              )
            )
      case ResponseFrame.BodyEnd(_, None, _)           => pending.set(0L)
      case ResponseFrame.ErrorBodyEnd(_, Some(ctx), _) =>
        updateMetrics(req, ctx.value, errored = true) *> pending.set(0L)
      case ResponseFrame.ErrorBodyEnd(_, None, _) => pending.set(0L)
      case _                                      => IO.unit

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(
        instruments.incomingRequestCount.inc(
          nameAttribute,
          layerAttribute,
          req.userAgent.attribute
        ) *> IO.ref(0L)
      )
      .flatMap { responseBytes =>
        Stream.resource(instruments.recordBatch(nameAttribute, layerAttribute)) >>
          downstream(req)
            .evalTap(frame => responseBytes.update(_ + frame.byteSize) *> onFrame(req, responseBytes)(frame))
      }

  override def healthCheck: Check = downstream.healthCheck

  override def dependencies: Map[String, Remote] = Map("instrumented" -> downstream)
}

object Instrumented {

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
