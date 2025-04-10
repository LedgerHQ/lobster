package lobster.pillars
import cats.effect.*
import fs2.io.file.Path
import lobster.LobsterClient
import lobster.LobsterServer
import lobster.RemoteDesc
import lobster.events.*
import lobster.http4s.http4sInterpreter
import lobster.scribe.defaultLevel
import pillars.*
import scribe.*

def infos: AppInfo = BuildInfo.toAppInfo

def runPillars(proxy: RemoteDesc, path: Path) = {

  def run: Run[IO, IO[Unit]] =
    (for
      bus    <- EventBus.apply.toResource
      client <- LobsterClient.of
      remote <- http4sInterpreter(Observability[IO].metrics, client, bus.publish).runA(proxy)
      server = LobsterServer.of(config.api.http.host, config.api.http.port, remote)
      events <- bus.subscribe
      logger = lobster.scribe
        .eventLogger(events, defaultLevel)(using pillars.logger)
        .compile
        .drain
        .toResource
      _ <- IO.both(server.useForever, logger.useForever).toResource
    yield ()).useForever

  Pillars.apply(infos, Seq.empty, path).use(run(using _))
}
