package lobster.pillars
import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import lobster.events.Event
import lobster.events.EventBus
import lobster.scripting.*
import org.typelevel.log4cats.extras.LogLevel
import pillars.AppInfo
import pillars.BuildInfo
import pillars.Controller
import pillars.Controller.HttpEndpoint
import pillars.Pillars
import pillars.Run
import pillars.config
import pillars.logger
import pillars.server
import scribe.*
import scribe.LogRecord
import scribe.mdc.MDC
import scribe.message.LoggableMessage
import sttp.model.StatusCode
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody

class PillarsApp(topology: Topology) extends pillars.EntryPoint {

  val jrpc = endpoint
    .name("jrpc endpoint")
    .post
    .in(jsonBody[lobster.BatchedJrpcRequest])
    .out(statusCode)
    .out(jsonBody[lobster.BatchedJrpcResponse])

  // TODO why bother ?
  given Schema[lobster.BatchedJrpcRequest]  = Schema.any
  given Schema[lobster.BatchedJrpcResponse] = Schema.any

  def jrpcController(using rootRemote: lobster.Remote): Controller[IO] =
    val jrpcEP: HttpEndpoint[IO] = jrpc.serverLogic: (jsonRpcRequest) =>
      rootRemote(lobster.HttpRequest(null, jsonRpcRequest, null)).map:
        case lobster.HttpResponse(statusCode, body) => Right((StatusCode(statusCode), body))
        case lobster.http4s.Http4sError(response)   => Left((StatusCode(500), response))
        case lobster.Error.NoRemoteAvailable        => Left((StatusCode(503), "no remotes are available"))
    List(jrpcEP)
  end jrpcController

  override def app: pillars.App[IO] = new {
    // todo generate the build info (see quickstart https://pillars.dev/user-guide/10_quick-start.html)
    def buildInfo: BuildInfo = new BuildInfo {
      override def name: String        = "lobster"
      override def version: String     = "0.1.0"
      override def description: String = "Lobster is a jrpc proxy"
    }

    override def infos: AppInfo = buildInfo.toAppInfo
    override def run: Run[IO, IO[Unit]] =
      (for
        _      <- logger.info(s"📚 Welcome to ${config.name}!").toResource
        client <- createEmberClient
        bus    <- EventBus.apply.toResource
        remote <- topology(using client, bus.publish).toResource
        events <- bus.subscribe
        logger = lobster.scribe
          .eventLogger(events, _ => Level.Info)(using pillars.logger)
          .compile
          .drain
          .toResource
          .useForever
        srv = server.start(jrpcController(using remote))
        _ <- IO.both(srv, logger).toResource
      yield ()).useForever
  }
}

def quickRun(topology: Topology): Unit =
  val program = new PillarsApp(topology)
  program.main(Array("--config", "/tmp/conf"))
