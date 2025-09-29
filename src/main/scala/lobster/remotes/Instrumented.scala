package lobster
package remotes

import cats.effect.*
import org.typelevel.otel4s.Attribute

case class Instrumented(instruments: Instruments, downstream: HttpRemote) extends Remote {
  def updateMetrics(req: HttpRequest)(res: WireResponse): IO[Unit] =
    val attributes = Vector.concat(
      Instrumented.requestMetricsAttributes(req.byID(res.id)),
      Instrumented.responseMetricsAttributes(res)
    )
    instruments.requestCount.inc(attributes*)

  override def apply(req: HttpRequest): Resource[IO, RouteResult] =
    downstream(req).map {
      case RouteResult.Found(res) =>
        val instrumented = fs2.Stream.resource(instruments.recordBatch) >> res.body.evalTap(updateMetrics(req))
        RouteResult.Found(res.copy(body = instrumented))
      case RouteResult.NotFound => RouteResult.NotFound
    }

  override def healthCheck: IO[Boolean] = downstream.healthCheck
}

object Instrumented {

  def requestMetricsAttributes(req: WireRequest): Vector[Attribute[?]] =
    Vector(
      Attribute("method", req.method)
    )

  def responseMetricsAttributes(res: WireResponse): Vector[Attribute[?]] =
    res.error match
      case Some(error) =>
        Vector(
          Attribute("success", false),
          Attribute("error.code", error.code.toLong)
        )
      case None =>
        Vector(
          Attribute("success", true)
        )

}
