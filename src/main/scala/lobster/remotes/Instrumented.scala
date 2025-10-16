package lobster
package remotes

import cats.effect.*
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter

case class Instrumented(instruments: Instruments, downstream: Remote) extends Remote {

  private def requestMetricsAttributes(req: WireRequest): Vector[Attribute[?]] =
    Vector(
      Attribute("method", req.method)
    )

  private def responseMetricsAttributes(res: WireResponse): Vector[Attribute[?]] =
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

  def updateMetrics(req: HttpRequest)(res: WireResponse): IO[Unit] =
    val attributes = Vector.concat(
      requestMetricsAttributes(req.byID(res.id)),
      responseMetricsAttributes(res)
    )
    instruments.requestCount.inc(attributes*)

  override def apply(req: HttpRequest): Resource[IO, RouteResult] =
    downstream(req).map {
      case RouteResult.Found(res) =>
        val updated = res.body match
          case body: ResponseBody.Tokens =>
            val instrumented = fs2.Stream.resource(instruments.recordBatch) >> body.stream
            res.copy(body = body.copy(stream = instrumented))
          case body: ResponseBody.Items =>
            val instrumented = fs2.Stream.resource(instruments.recordBatch) >> body.stream.evalTap(updateMetrics(req))
            res.copy(body = body.copy(stream = instrumented))
          case _: ResponseBody.Merged => res // noop for the moment until we figure out a good way to instrument
        RouteResult.Found(updated)
      case RouteResult.NotFound => RouteResult.NotFound
    }

  override def healthCheck: IO[Boolean] = downstream.healthCheck.flatTap(instruments.recordHealth)
}

object Instrumented {

  def init(meter: Meter[IO], name: String, remote: Remote): IO[Remote] =
    Instruments.init(meter, name).map(instruments => Instrumented(instruments, remote))

}
