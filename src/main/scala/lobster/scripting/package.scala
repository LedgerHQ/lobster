package lobster.scripting

import cats.effect.*
import fs2.io.file.Path
import java.nio.file.FileSystems
import java.nio.file.Paths
import lobster.*
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.events.*
import lobster.http4s.Http4sRemote
import lobster.pillars.runPillars
import org.http4s.Uri
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import scala.jdk.CollectionConverters.*


val createEmberClient: ResourceIO[Client[IO]] = EmberClientBuilder.default[IO].build
