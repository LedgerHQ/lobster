package lobster.scripting

import cats.effect.*
import lobster.*
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.events.*
import lobster.http4s.Http4sRemote
import lobster.http4s.ServerSetup
import lobster.logger.*
import org.http4s.Uri
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.log4cats.extras.LogLevel
import cats.syntax.all.*

import scala.io.Source

extension (guarded: Remote)
  def protect(config: CircuitBreakerRemote.Config): IO[Remote] = CircuitBreakerRemote.build(guarded, config)
  def trace(using publish: Event => IO[Unit] = EventBus.noopPublish): Remote = new Tracer(guarded)

def http(uri: String)(using client: Client[IO]): Remote = http(Uri.unsafeFromString(uri))
def http(uri: Uri)(using client: Client[IO]): Remote    = Http4sRemote.builder(client, uri)

val createEmberClient: ResourceIO[Client[IO]] = EmberClientBuilder.default[IO].build

type Env = Map[String, String]
type Publisher = Event => IO[Unit]
type Topology = (Env, Client[IO], Publisher) ?=> IO[Remote]
def defaultEnv(topology: Topology, envFile: Option[String] = None, port: Int = 8082): Resource[IO, ExitCode] =
  for
    client     <- createEmberClient
    bus        <- EventBus.apply.toResource
    subscriber <- bus.subscribe
    env <- envFile.fold(Resource.pure(sys.env))(loadEnv)
    remote     <- topology(using env, client, bus.publish).toResource
    logger = eventLogger(subscriber, _ => LogLevel.Info).compile.drain.toResource.useForever
    server = ServerSetup.serve(ServerSetup.httpApp(remote), port).useForever
    _ <- IO.both(server, logger).toResource
  yield ExitCode.Success

/**
 * To be used in scripts, just provide the topology and it will run the program.
 * The topology can be written succintly like this:
 * ```
 * val topology: Topology = http(Uri)
 * ```
 *
 *
 * @param topology is a function that we can inject a client and a publisher and return a Remote
 */
def quickRun(topology: Topology, envFile: String = ""): Unit =
  val program = new IOApp.Simple:
    override def run: IO[Unit] = defaultEnv(topology, Option.unless(envFile != "")(envFile)).useForever
  program.main(Array.empty)

/**
 * @param envFile
 * @return the sys.env merged with the content of the file
 */
def loadEnv(envFile: String): ResourceIO[Map[String, String]] =
  Resource.fromAutoCloseable(IO(Source.fromFile(envFile)))
    .map(_.getLines().toList)
    .map(_.map(_.split("=")).map { case Array(k, v) => k -> v }.toMap)
    .map(_ ++ sys.env)