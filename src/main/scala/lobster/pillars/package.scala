package lobster.pillars
import cats.effect.*
import fs2.io.file.Path
import lobster.RemoteDesc
import lobster.events.*
import lobster.http4s.http4sInterpreter
import lobster.scribe.defaultLevel
import lobster.scripting.*
import lobster.tapir.*
import org.http4s.ember.client.EmberClientBuilder
import pillars.*
import scribe.*

def infos: AppInfo = BuildInfo.toAppInfo

def runPillars[T](proxy: RemoteDesc, path: Path) = {
  def run: Run[IO, IO[Unit]] =
    (for
      client <- EmberClientBuilder.default[IO].build
      bus    <- EventBus.apply.toResource
      remote <- http4sInterpreter(client, bus.publish).runA(proxy)
      events <- bus.subscribe
      logger  = lobster.scribe
                  .eventLogger(events, defaultLevel)(using pillars.logger)
                  .compile
                  .drain
                  .toResource
                  .useForever
      srv     = pillars.server.start(List(jrpcEP(remote)))
      _      <- IO.both(srv, logger).toResource
    yield ()).useForever

  Pillars.apply(infos, path).use(run(using _))
}