package lobster.syntax

import cats.effect.*
import lobster.*
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.events.*
import lobster.http4s.ServerSetup
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.log4cats.extras.LogLevel
import lobster.logger.*

extension(guarded: Remote)
  def protect(config: CircuitBreakerRemote.Config): IO[Remote] = CircuitBreakerRemote.build(guarded, config)
  def trace(using publish: Event => IO[Unit] = EventBus.noopPublish): Remote = new Tracer(guarded)

val createEmberClient: ResourceIO[Client[IO]] = EmberClientBuilder.default[IO].build

def defaultEnv(topology: (Client[IO], Event => IO[Unit]) ?=> IO[Remote]): Resource[IO, ExitCode] =
  for
    client <- createEmberClient
    bus <- EventBus.apply.toResource
    subscriber <- bus.subscribe
    remote <- topology(using client, bus.publish).toResource
    logger = eventLogger(subscriber, _ => LogLevel.Info).compile.drain.toResource.useForever
    server = ServerSetup.serve(ServerSetup.httpApp(remote), 8082).useForever
    _ <- IO.both(server, logger).toResource
  yield ExitCode.Success


/**
 * To be used in scripts, just provide the topology and it will run the program
 * @param topology is a function that we can inject a client and a publisher and return a Remote
 */
def quickRun(topology: (Client[IO], Event => IO[Unit]) ?=> IO[Remote]): Unit =
  val program = new IOApp.Simple:
    override def run: IO[Unit] = defaultEnv(topology).useForever
  program.main(Array.empty)