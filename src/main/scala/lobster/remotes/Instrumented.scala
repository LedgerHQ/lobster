// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.*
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

  private def updateMetrics(req: HttpRequest, id: RequestID, errored: Boolean): IO[Unit] =
    val attributes = Vector(
      nameAttribute,
      layerAttribute,
      Attribute("method", req.byID.get(id).fold("unknown")(_.method.value)),
      Attribute("success", !errored)
    )
    instruments.requestCount.inc(attributes*)

  private def onFrame(req: HttpRequest)(frame: ResponseFrame): IO[Unit] =
    frame match
      case ResponseFrame.BodyEnd(_, Some(ctx)) => updateMetrics(req, ctx.value, errored = false)
      case ResponseFrame.Error(id, _, _)       => updateMetrics(req, id, errored = true)
      case _                                   => IO.unit

  def apply(req: HttpRequest): IO[RouteResult] =
    instruments.incomingRequestCount.inc(nameAttribute, layerAttribute) *>
      IO.ref(0L).flatMap { bytesRef =>
        downstream(req).map {
          case RouteResult.Found(res) =>
            val updated = fs2.Stream.resource(instruments.recordBatch(nameAttribute, layerAttribute))
              >> res.body
                .evalTap(frame => bytesRef.update(_ + frame.byteSize) *> onFrame(req)(frame))
                .onFinalize(bytesRef.get.flatMap(instruments.recordBatchBytes(_, nameAttribute, layerAttribute)))
            RouteResult.Found(res.copy(body = updated))
          case RouteResult.NotFound => RouteResult.NotFound
        }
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
