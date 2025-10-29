package lobster
package remotes

import cats.effect.*
import cats.syntax.all.*
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter

case class Instrumented(name: String, instruments: Instruments, downstream: Remote) extends Remote {
  private val nameAttribute = Attribute("remote.name", name)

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

  private def updateMetricsOnItem(req: HttpRequest)(res: WireResponse): IO[Unit] =
    val attributes = Vector(nameAttribute)
      .appendedAll(requestMetricsAttributes(req.byID(res.id)))
      .appendedAll(responseMetricsAttributes(res))

    instruments.requestCount.inc(attributes*)

  private def updateMetricsOnTokens(req: HttpRequest): IO[Unit] =
    req.body.values.traverse_ { wire =>
      val attributes = Vector(nameAttribute)
        .appendedAll(requestMetricsAttributes(wire))

      instruments.requestCount.inc(attributes*)
    }

  override def apply(req: HttpRequest): IO[RouteResult] =
    downstream(req).map {
      case RouteResult.Found(res) =>
        val updated = res.body match
          case body: ResponseBody.Tokens =>
            val instrumented = fs2.Stream.resource(instruments.recordBatch(nameAttribute))
              >> fs2.Stream.eval(updateMetricsOnTokens(req))
              >> body.stream
            res.copy(body = body.copy(stream = instrumented))
          case body: ResponseBody.Items =>
            val instrumented =
              fs2.Stream.resource(instruments.recordBatch(nameAttribute)) >> body.stream.evalTap(
                updateMetricsOnItem(req)
              )
            res.copy(body = body.copy(stream = instrumented))
          case _: ResponseBody.Merged => res // noop for the moment until we figure out a good way to instrument
        RouteResult.Found(updated)
      case RouteResult.NotFound => RouteResult.NotFound
    }

  override def healthCheck: IO[Boolean] = downstream.healthCheck.flatTap(instruments.recordHealth(_, nameAttribute))
}

object Instrumented {

  def init(meter: Meter[IO], name: String, remote: Remote): IO[Remote] =
    Instruments.init(meter).map(instruments => Instrumented(name, instruments, remote))

}
