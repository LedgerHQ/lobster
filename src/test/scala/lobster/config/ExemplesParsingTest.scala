package lobster.config

import java.nio.file.Files
import java.nio.file.Path

class ExemplesParsingTest extends munit.FunSuite {

  Files
    .walk(Path.of("./exemples"))
    .forEach: path =>
      if path.toString.endsWith(".toml") then
        test(s"Parsing exemple file: $path"):
          val conf = parse(Files.readString(path))
          assert:
            clue(path)
            clue(conf)
            conf.isRight

}
