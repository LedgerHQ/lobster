package lobster.scripting.dsl

import cats.effect.IO
import cats.effect.ResourceApp
import cats.effect.kernel.Resource
import lobster.HttpRequest
import lobster.RemoteDesc
import lobster.Response
import lobster.events.EventBus
import lobster.http4s.ServerSetup
import lobster.http4s.http4sInterpreter
import lobster.logger.eventLogger
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.log4cats.extras.LogLevel
export scala.concurrent.duration.FiniteDuration
export scala.concurrent.duration.FiniteDuration.*

def endpoint(uri: String, authToken: String = ""): RemoteDesc =
  RemoteDesc.Endpoint(uri, authToken)

def balance(remotes: (RemoteDesc, Int)*): RemoteDesc =
  RemoteDesc.LoadBalancer(remotes.toList)

def switch(default: RemoteDesc)(remotes: (String, RemoteDesc)*): RemoteDesc =
  RemoteDesc.Switch(remotes.toList, default)

extension (desc: RemoteDesc)
  def circuit(maxFailures: Int, resetTimeout: FiniteDuration, maxResetTimeout: FiniteDuration): RemoteDesc =
    RemoteDesc.CircuitBreaker(desc, maxFailures, resetTimeout, maxResetTimeout)

  def fallback(fallback: RemoteDesc): RemoteDesc =
    RemoteDesc.FallBack(desc, fallback)

  def mapRequest(f: HttpRequest => HttpRequest): RemoteDesc =
    RemoteDesc.MapRequest(desc, f)

  def mapResponse(f: Response => Response): RemoteDesc =
    RemoteDesc.MapResponse(desc, f)

def run(desc: RemoteDesc, port: Int): Unit =
  val app = new ResourceApp.Simple:
    def run: Resource[IO, Unit] = for
      client     <- EmberClientBuilder.default[IO].build
      bus        <- EventBus.apply.toResource
      subscriber <- bus.subscribe
      remote     <- http4sInterpreter(client, bus.publish).runA(desc)
      logger = eventLogger(subscriber, _ => LogLevel.Info).compile.drain.toResource.useForever
      server = ServerSetup.serve(ServerSetup.httpApp(remote), port).useForever
      _ <- IO.both(server, logger).toResource
    yield ()

  app.main(Array.empty)
