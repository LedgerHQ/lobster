package lobster.scripting

import cats.effect.IO
import cats.effect.ResourceApp
import cats.effect.kernel.Resource
import lobster.RemoteDesc
import lobster.events.EventBus
import lobster.http4s.ServerSetup
import lobster.http4s.http4sInterpreter
import lobster.logger.eventLogger
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.log4cats.extras.LogLevel
export scala.concurrent.duration.FiniteDuration
export scala.concurrent.duration.FiniteDuration.*

def endpoint(uri: String, authToken: String): RemoteDesc =
  RemoteDesc.Endpoint(uri, authToken)

def circuit(
    guarded: RemoteDesc,
    maxFailures: Int,
    resetTimeout: FiniteDuration,
    maxResetTimeout: FiniteDuration
): RemoteDesc =
  RemoteDesc.CircuitBreaker(guarded, maxFailures, resetTimeout, maxResetTimeout)

def balance(remotes: List[(RemoteDesc, Int)]): RemoteDesc =
  RemoteDesc.LoadBalancer(remotes)

def fallback(primary: RemoteDesc, fallback: RemoteDesc): RemoteDesc =
  RemoteDesc.FallBack(primary, fallback)

def switch(remotes: List[(String, RemoteDesc)], default: RemoteDesc): RemoteDesc =
  RemoteDesc.Switch(remotes, default)

def run(desc: RemoteDesc): Unit =
  val app = new ResourceApp.Simple:
    def run: Resource[IO, Unit] = for
      client     <- EmberClientBuilder.default[IO].build
      bus        <- EventBus.apply.toResource
      subscriber <- bus.subscribe
      remote     <- http4sInterpreter(client, bus.publish).runA(desc)
      logger = eventLogger(subscriber, _ => LogLevel.Info).compile.drain.toResource.useForever
      server = ServerSetup.serve(ServerSetup.httpApp(remote), 8878).useForever
      _ <- IO.both(server, logger).toResource
    yield ()

  app.main(Array.empty)
