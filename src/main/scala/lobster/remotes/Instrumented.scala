package lobster
package remotes

import cats.data.OptionT
import cats.effect.*
import org.typelevel.otel4s.Attribute

case class Instrumented(instruments: Instruments, downstream: Http4sRemote) extends Remote {
  def updateMetrics(res: JrpcResponse): IO[Unit] =
    val attributes = Vector.concat(
      Instrumented.requestMetricsAttributes(res.request),
      Instrumented.responseMetricsAttributes(res.wire)
    )
    instruments.requestCount.inc(attributes*)

  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    downstream(req).map { res =>
      val instrumented = fs2.Stream.resource(instruments.recordBatch) >> res.body.evalTap(updateMetrics)
      res.copy(body = instrumented)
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
