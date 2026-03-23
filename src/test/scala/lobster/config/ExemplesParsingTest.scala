// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.config

import java.nio.file.Files
import java.nio.file.Path

class ExamplesParsingTest extends munit.FunSuite {

  val ignored = Set[String]()

  def parseEnvFile(path: Path): Map[String, String] =
    def parseLine(line: String): (String, String) =
      val IArray(key, value) = IArray.from(line.split("=", 2))
      key.trim -> value.trim

    Files.readString(path).linesIterator.map(parseLine).toMap

  Files
    .walk(Path.of("./docs/topology-examples"))
    .filter(path => !ignored.contains(path.toString))
    .forEach: path =>
      if path.toString.endsWith(".toml") then
        test(s"Parsing example file: $path"):
          val envPath = path.resolveSibling(path.getFileName.toString.replace(".toml", ".env"))
          val env     = if Files.exists(envPath) then parseEnvFile(envPath) else Map.empty

          val conf = parse(Files.readString(path), env)

          assert:
            clue(path)
            clue(conf)
            conf.isRight

}
