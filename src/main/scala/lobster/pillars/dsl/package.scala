package lobster.pillars.dsl

import cats.effect.*
import fs2.io.file.Path
import java.nio.file.FileSystems
import java.nio.file.Paths
import lobster.*
import lobster.pillars.runPillars
import scala.jdk.CollectionConverters.*

/** Create a Path inside a jar */
private def resourcePath(pathStr: String): IO[Path] = IO {
  val uri = ClassLoader.getSystemClassLoader.getResource(pathStr).toURI
  println(s"🚬 $uri")
  val path =
    uri.getScheme match
      case "jar" => FileSystems.newFileSystem(uri, Map.empty[String, Any].asJava).getPath(pathStr)
      case _     => Paths.get(uri)
  Path.fromNioPath(path)
}

def quickPillarsAppIO(desc: RemoteDesc) =
  resourcePath("pillars/quickrun.yaml")
    .flatMap(runPillars(desc, _))

def quickPillarsApp(desc: RemoteDesc): Unit =
  val app = new IOApp.Simple:
    override def run: IO[Unit] = quickPillarsAppIO(desc)
  app.main(Array.empty)
