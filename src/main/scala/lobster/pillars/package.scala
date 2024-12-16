package lobster.pillars
import cats.effect.*
import fs2.io.file.Path
import lobster.RemoteDesc
import lobster.events.*
import lobster.http4s.http4sInterpreter
import lobster.scribe.defaultLevel
import lobster.tapir.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.netty.client.NettyClientBuilder
import pillars.*
import scribe.*
import pillars.httpclient.*

def infos: AppInfo = BuildInfo.toAppInfo

def nettyClient =
  NettyClientBuilder[IO]
    .withNativeTransport
    .resource

def runPillars[T](proxy: RemoteDesc, path: Path) = {
  def run: Run[IO, IO[Unit]] =
    (for
      client <- EmberClientBuilder.default[IO].build
      client2 <- nettyClient
      bus    <- EventBus.apply.toResource
      remote <- http4sInterpreter(client2, bus.publish).runA(proxy)
      events <- bus.subscribe
      logger = lobster.scribe
        .eventLogger(events, defaultLevel)(using pillars.logger)
        .compile
        .drain
        .toResource
        .useForever
      srv = pillars.server.start(List(jrpcEP(remote)))
      _ <- IO.both(srv, logger).toResource
    yield ()).useForever

  Pillars.apply(infos, Seq(HttpClient), path).use(run(using _))
}
