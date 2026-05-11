// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.*
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter

case class Instrumented(name: String, instruments: Instruments, downstream: Remote) extends Remote {
  private val nameAttribute = Attribute("remote.name", name)

  private def updateMetrics(req: HttpRequest, id: RequestID, errored: Boolean): IO[Unit] =
    val attributes = Vector(
      nameAttribute,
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
    instruments.incomingRequestCount.inc(nameAttribute) *>
      IO.ref(0L).flatMap { bytesRef =>
        downstream(req).map {
          case RouteResult.Found(res) =>
            val updated = fs2.Stream.resource(instruments.recordBatch(nameAttribute))
              >> res.body
                .evalTap(frame => bytesRef.update(_ + frame.byteSize) *> onFrame(req)(frame))
                .onFinalize(bytesRef.get.flatMap(instruments.recordBatchBytes(_, nameAttribute)))
            RouteResult.Found(res.copy(body = updated))
          case RouteResult.NotFound => RouteResult.NotFound
        }
      }

  override def healthCheck: IO[Boolean] = downstream.healthCheck.flatTap(instruments.recordHealth(_, nameAttribute))

  override def dependencies: Map[String, Remote] = Map("instrumented" -> downstream)
}

object Instrumented {

  def init(meter: Meter[IO], name: String, remote: Remote): IO[Remote] =
    Instruments.init(meter).map(instruments => Instrumented(name, instruments, remote))

}
