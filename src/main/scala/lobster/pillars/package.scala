package lobster.pillars
import cats.effect.*
import fs2.io.file.Path
import lobster.RemoteDesc
import lobster.events.*
import lobster.http4s.http4sInterpreter
import lobster.scribe.defaultLevel
import lobster.tapir.*
import pillars.*
import pillars.httpclient.*
import scribe.*

def infos: AppInfo = BuildInfo.toAppInfo

def runPillars[T](proxy: RemoteDesc, path: Path) = {
  def run: Run[IO, IO[Unit]] =
    (for
      bus    <- EventBus.apply.toResource
      remote <- http4sInterpreter(Observability[IO].metrics, http, bus.publish).runA(proxy)
      events <- bus.subscribe
      logger = lobster.scribe
        .eventLogger(events, defaultLevel)(using pillars.logger)
        .compile
        .drain
        .toResource
        .useForever
      srv = pillars.server.start(List(jrpcEP(remote), flowchartEp(proxy)))
      _ <- IO.both(srv, logger).toResource
    yield ()).useForever

  Pillars.apply(infos, Seq(HttpClient), path).use(run(using _))
}
