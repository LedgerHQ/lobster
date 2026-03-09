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

  private def requestMetricsAttributes(req: WireRequest): Vector[Attribute[?]] =
    Vector(
      Attribute("method", req.method.value)
    )

  private def responseMetricsAttributes(res: LazyResponse[IO]): Vector[Attribute[?]] =
    Vector(Attribute("success", !res.errored))

  private def updateMetrics(req: HttpRequest)(res: LazyResponse[IO]): IO[Unit] =
    val attributes = Vector(nameAttribute)
      .appendedAll(requestMetricsAttributes(req.byID(res.id)))
      .appendedAll(responseMetricsAttributes(res))

    instruments.requestCount.inc(attributes*)

  def apply(req: HttpRequest): IO[RouteResult] =
    downstream(req).map {
      case RouteResult.Found(res) =>
        val updated = fs2.Stream.resource(instruments.recordBatch(nameAttribute))
          >> res.body.evalTap(updateMetrics(req))
        RouteResult.Found(res.copy(body = updated))
      case RouteResult.NotFound => RouteResult.NotFound
    }

  override def healthCheck: IO[Boolean] = downstream.healthCheck.flatTap(instruments.recordHealth(_, nameAttribute))

  override def dependencies: Map[String, Remote] = Map("instrumented" -> downstream)
}

object Instrumented {

  def init(meter: Meter[IO], name: String, remote: Remote): IO[Remote] =
    Instruments.init(meter).map(instruments => Instrumented(name, instruments, remote))

}
