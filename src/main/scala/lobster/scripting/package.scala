package lobster.scripting

import cats.effect.*
import fs2.io.file.Path
import java.nio.file.FileSystems
import java.nio.file.Paths
import lobster.*
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.events.*
import lobster.http4s.Http4sRemote
import lobster.http4s.ServerSetup
import lobster.log4cats.*
import lobster.pillars.runPillars
import org.http4s.Uri
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.log4cats.extras.LogLevel
import scala.jdk.CollectionConverters.*

extension (remote: Remote)
  def protect(config: CircuitBreakerRemote.Config): IO[Remote] = CircuitBreakerRemote.build(remote, config)
  def trace(using publish: Event => IO[Unit]): Remote          = new Tracer(remote)
  def contramap(f: HttpRequest => HttpRequest): Remote         = MapRequest(remote, f)
  def map(f: Response => Response): Remote                     = MapResponse(remote, f)

def http(uri: String)(using client: Client[IO]): Remote = http(Uri.unsafeFromString(uri))
def http(uri: Uri)(using client: Client[IO]): Remote    = Http4sRemote.builder(client, uri)

val createEmberClient: ResourceIO[Client[IO]] = EmberClientBuilder.default[IO].build

type Topology = (Client[IO], Event => IO[Unit]) ?=> IO[Remote]
def defaultEnv(topology: Topology, port: Int = 8082): Resource[IO, ExitCode] =
  for
    client     <- createEmberClient
    bus        <- EventBus.apply.toResource
    subscriber <- bus.subscribe
    remote     <- topology(using client, bus.publish).toResource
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
def quickRun(topology: Topology): Unit =
  val program = new IOApp.Simple:
    override def run: IO[Unit] = defaultEnv(topology).useForever
  program.main(Array.empty)

/** Create a Path inside a jar */
private def resourcePath(pathStr: String): Path =
  val uri = ClassLoader.getSystemClassLoader.getResource(pathStr).toURI
  val path =
    uri.getScheme match
      // TODO grosse IO ici
      case "jar" => FileSystems.newFileSystem(uri, Map.empty[String, Any].asJava).getPath(pathStr)
      case _     => Paths.get(uri)
  Path.fromNioPath(path)

def quickPillarsApp(topology: Topology): Unit =
  val app = new IOApp.Simple:
    override def run: IO[Unit] = runPillars(topology, resourcePath("pillars/quickrun.yaml"))
  app.main(Array.empty)
