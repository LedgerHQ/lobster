package lobster.pillars
import cats.effect.*
import fs2.io.file.Path
import lobster.events.EventBus
import lobster.scripting.*
import pillars.AppInfo
import pillars.BuildInfo
import pillars.Controller
import pillars.Controller.HttpEndpoint
import pillars.Pillars
import pillars.Run
import pillars.logger
import pillars.server
import scribe.*
import scribe.mdc.MDC
import sttp.model.StatusCode
import sttp.tapir.*
import sttp.tapir.json.circe.jsonBody

// TODO use buildinfo in sbt
def buildInfo: BuildInfo = new BuildInfo {
  override def name: String        = "lobster"
  override def version: String     = "0.1.0"
  override def description: String = "Lobster is a jrpc proxy"
}
def infos: AppInfo = buildInfo.toAppInfo

def runPillars(topology: Topology, path: Path): IO[Unit] =
  // why bother ?
  given Schema[lobster.BatchedJrpcRequest]  = Schema.any
  given Schema[lobster.BatchedJrpcResponse] = Schema.any
  val jrpc = endpoint
    .name("jrpc endpoint")
    .post
    .in(extractFromRequest(_.uri))
    .in(queryParams)
    .in(jsonBody[lobster.BatchedJrpcRequest])
    .out(statusCode)
    .out(jsonBody[lobster.BatchedJrpcResponse])

  def jrpcController(using rootRemote: lobster.Remote): Controller[IO] =
    val jrpcEP: HttpEndpoint[IO] = jrpc.serverLogic: (uri, queryParams, jsonRpcRequest) =>
      rootRemote(lobster.HttpRequest(uri.toString, jsonRpcRequest, queryParams.toMap)).map:
        case lobster.HttpResponse(statusCode, body) => Right((StatusCode(statusCode), body))
        case lobster.http4s.Http4sError(response)   => Left((StatusCode(500), response))
        case lobster.Error.NoRemoteAvailable        => Left((StatusCode(503), "no remotes are available"))
    List(jrpcEP)
  end jrpcController

  def run: Run[IO, IO[Unit]] =
    (for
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

  Pillars.apply(infos, path).use(run(using _))
