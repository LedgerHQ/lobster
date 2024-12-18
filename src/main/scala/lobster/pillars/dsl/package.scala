package lobster.pillars.dsl

import cats.effect.*
import fs2.io.file.Path
import java.net.URI
import java.nio.file.FileSystems
import java.nio.file.Paths
import lobster.*
import lobster.pillars.runPillars
import scala.jdk.CollectionConverters.*
import scala.util.Try

/**
 * Pillars needs a fs2 Path to bootstrap the application. This class provides a method to get a Path
 * - from a resource file either in the classpath or in a jar
 * - or from a file system path
 */
class ResourceHack {

  def resourcePath(pathStr: String): IO[Option[Path]] = IO {
    getUri(pathStr).map: uri =>
      println(s"ResourceHack: $uri")
      val path =
        uri.getScheme match
          case "jar" =>
            val fs = Try(FileSystems.getFileSystem(uri))
              .getOrElse(FileSystems.newFileSystem(uri, Map.empty[String, Any].asJava))
            fs.getPath(pathStr)
          case _ => Paths.get(uri)
      Path.fromNioPath(path)
  }

  private def getUri(pathStr: String): Option[URI] =
    getFromResource(pathStr).orElse(getFromFilesystem(pathStr))

  private def getFromFilesystem(pathStr: String): Option[URI] =
    val p = Paths.get(pathStr)
    Option.when(p.toFile.exists)(p.toUri)

  private def getFromResource(pathStr: String): Option[URI] =
    Option(getClass.getClassLoader.getResource(pathStr)).map(_.toURI)
}

def quickPillarsAppIO(desc: RemoteDesc, conf: String = "pillars/quickrun.yaml") =
  ResourceHack()
    .resourcePath(conf)
    .flatMap:
      case None       => IO.println(s"🟥 Pillars configuration file not found: $conf. Pillars can't run.")
      case Some(path) => runPillars(desc, path)

def quickPillarsApp(desc: RemoteDesc): Unit =
  val app = new IOApp.Simple:
    override def run: IO[Unit] = quickPillarsAppIO(desc)
  app.main(Array.empty)
