package lobster.config

import java.nio.file.Files
import java.nio.file.Path

class ExamplesParsingTest extends munit.FunSuite {

  val excludes = Set("./examples/multiple-endpoints.toml")

  def parseEnvFile(path: Path): Map[String, String] =
    def parseLine(line: String): (String, String) =
      val Array(key, value) = line.split("=", 2)
      key.trim -> value.trim

    Files.readString(path).linesIterator.map(parseLine).toMap

  Files
    .walk(Path.of("./examples"))
    .forEach: path =>
      if path.toString.endsWith(".toml") then
        if excludes.contains(path.toString) then test(s"Parsing exemple file: $path".ignore) {}
        else
          test(s"Parsing exemple file: $path"):
            val envPath = path.resolveSibling(path.getFileName.toString.replace(".toml", ".env"))
            val env     = if Files.exists(envPath) then parseEnvFile(envPath) else Map.empty

            val conf = parse(Files.readString(path), env)

            assert:
              clue(path)
              clue(conf)
              conf.isRight

}
