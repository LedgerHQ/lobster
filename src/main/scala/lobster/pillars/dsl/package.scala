package lobster.pillars.dsl

import cats.effect.*
import fs2.io.file.Path
import java.nio.file.FileSystems
import java.nio.file.Paths
import lobster.*
import lobster.pillars.runPillars
import scala.jdk.CollectionConverters.*

/** Create a Path inside a jar */
private def resourcePath(pathStr: String): Path =
  val uri = ClassLoader.getSystemClassLoader.getResource(pathStr).toURI
  val path =
    uri.getScheme match
      // TODO grosse IO ici
      case "jar" => FileSystems.newFileSystem(uri, Map.empty[String, Any].asJava).getPath(pathStr)
      case _     => Paths.get(uri)
  Path.fromNioPath(path)

def quickPillarsApp(desc: RemoteDesc): Unit =
  val app = new IOApp.Simple:
    override def run: IO[Unit] = runPillars(desc, resourcePath("pillars/quickrun.yaml"))
  app.main(Array.empty)
