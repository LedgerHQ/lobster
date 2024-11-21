package lobster.pillars
import cats.effect.*
import fs2.io.file.Path
import lobster.events.*
import lobster.tapir.*
import pillars.*
import lobster.scripting.*
import cats.syntax.all.*
import scribe.*

def infos: AppInfo = BuildInfo.toAppInfo

def runPillars(topology: Topology, path: Path): IO[Unit] =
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
      srv = pillars.server.start(List(jrpcEP(remote)))
      _ <- IO.both(srv, logger).toResource
    yield ()).useForever

  Pillars.apply(infos, path).use(run(using _))
