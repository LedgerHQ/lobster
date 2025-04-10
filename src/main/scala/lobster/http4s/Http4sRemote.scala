package lobster.http4s

import cats.data.OptionT
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.effect.kernel.Resource.ExitCase
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import java.nio.channels.ClosedChannelException
import java.util.concurrent.TimeUnit
import lobster.HttpRequest
import lobster.HttpResponse
import lobster.JrpcError
import lobster.JrpcRequest
import lobster.JrpcResponse
import lobster.Remote
import lobster.ResponseBody
import lobster.circe.given
import lobster.http4s.EntityDecoders.given
import org.http4s.*
import org.http4s.circe.*
import org.http4s.client.Client
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Histogram
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

class Http4sRemote(client: Client[IO], uri: Uri, check: IO[Boolean], instr: Http4sRemote.Instruments) extends Remote {
  val base = Request[IO](method = Method.POST, uri = uri)

  private def makeError(status: Status, req: HttpRequest, data: Json) =
    val error = JrpcError(-32603, "Internal error", data.some)
    HttpResponse(status.code, req.body.map(jrpcReq => JrpcResponse(jrpcReq.id, None, error = error.some)))

  def call(req: HttpRequest, retries: Int): IO[HttpResponse] = instr.recordBatch.surround {
    val request = base.withEntity(req.body.asJson)
    client
      .run(request)
      .use { response =>
        val jrpcBody = response.attemptAs[ResponseBody].map(body => HttpResponse(response.status.code, body))
        val jsonBody = response.attemptAs[Json].map(json => makeError(response.status, req, json))
        val strBody  = response.as[String].map(body => makeError(response.status, req, body.asJson))

        (jrpcBody orElse jsonBody).getOrElseF(strBody)
      }
      .handleErrorWith:
        // this error is likely linked to the server closing abruptly the connection
        // here we retry a maximum of 5 times with a small delay for the dust to settle
        // This could be greatly improved using a proper `Retry` remote
        // Also this could be a Client[IO] middleware
        case e: ClosedChannelException =>
          def msg = s"Http4sRemote($uri): ClosedChannelException (retries left: $retries)"
          if retries > 0
          then scribe.cats.io.warn(msg).andWait(50.millis) *> call(req, retries - 1)
          else scribe.cats.io.error(msg).as(makeError(Status.InternalServerError, req, e.toString.asJson))
      .flatTap { res =>
        val requestByID = req.body.map(req => req.id -> req).toList.toMap
        res.body.toNel.traverse { res =>
          val attributes = Vector.concat(
            requestByID.get(res.id).foldMap(Http4sRemote.requestMetricsAttributes),
            Http4sRemote.responseMetricsAttributes(res)
          )
          instr.requestCount.inc(attributes*)
        }
      }
  }
  override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
    OptionT.liftF(call(req, 5))

  override def healthCheck: IO[Boolean] = check
}

object Http4sRemote {

  def requestMetricsAttributes(req: JrpcRequest): Vector[Attribute[?]] =
    Vector(
      Attribute("method", req.method)
    )

  def responseMetricsAttributes(res: JrpcResponse): Vector[Attribute[?]] =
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

  case class Instruments(
      batchCount: Counter[IO, Long],
      batchDuration: Histogram[IO, Long],
      requestCount: Counter[IO, Long]
  ):
    def recordBatch: Resource[IO, Unit] =
      batchDuration
        .recordDuration(TimeUnit.MILLISECONDS)
        .onFinalizeCase:
          case ExitCase.Succeeded =>
            batchCount.inc(Attribute("status", "success"))
          case ExitCase.Errored(e) =>
            batchCount.inc(Attribute("status", "error"), Attribute("error.class", e.getClass.getName))
          case ExitCase.Canceled =>
            batchCount.inc(Attribute("status", "canceled"))

  object Instruments {
    def init(meter: Meter[IO], name: String): IO[Instruments] =
      // for units conventions, see https://opentelemetry.io/docs/specs/semconv/general/metrics/#instrument-units

      val batchNumber = meter
        .counter[Long](s"lobster.remote.$name.batch.number")
        .withDescription("Number of network round trips (batches made by the http remote)")
        .withUnit("{batch}")

      val batchDuration = meter
        .histogram[Long](s"lobster.remote.$name.batch.duration")
        .withDescription("Histogram of network round trips")
        .withUnit("ms")

      val requestNumber = meter
        .counter[Long](s"lobster.remote.$name.request.number")
        .withDescription("Number of requests made by the http remote across all batches")
        .withUnit("{request}")

      (batchNumber.create, batchDuration.create, requestNumber.create).mapN(Instruments.apply)

    def noop: Instruments = Instruments(
      batchCount = Counter.noop[IO, Long],
      batchDuration = Histogram.noop[IO, Long],
      requestCount = Counter.noop[IO, Long]
    )
  }
}
