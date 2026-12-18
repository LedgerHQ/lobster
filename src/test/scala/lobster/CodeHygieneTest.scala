// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import munit.FunSuite
import scala.jdk.CollectionConverters.*
import scala.jdk.StreamConverters.*

/**
 * Mechanical static-hygiene checks enforced on every `sbt test` run (zero plugin fragility).
 */
class CodeHygieneTest extends FunSuite:

  private val mainRoot: Path = Paths.get("src/main/scala")

  private def scalaFilesUnder(root: Path): List[Path] =
    if !Files.exists(root) then Nil
    else
      Files
        .walk(root)
        .toScala(List)
        .filter(p => Files.isRegularFile(p) && p.toString.endsWith(".scala"))
        .sortBy(_.toString)

  private def stripLineComments(line: String): String =
    val idx = line.indexOf("//")
    if idx >= 0 then line.substring(0, idx) else line

  private def scanViolations(
      root: Path,
      allowlist: Set[String],
      predicate: String => Boolean
  ): List[String] =
    scalaFilesUnder(root).flatMap { path =>
      val rel = root.relativize(path).toString
      if allowlist.contains(rel) then Nil
      else
        Files
          .readAllLines(path, UTF_8)
          .asScala
          .zipWithIndex
          .collect {
            case (line, idx) if predicate(stripLineComments(line)) =>
              s"$rel:${idx + 1}: ${line.trim}"
          }
    }

  test("no new .allocated / .allocatedCase in src/main/scala (compose via Resource instead)") {
    val allowlist = Set(
      "lobster/remotes/WsRemote.scala",
      "lobster/DeferredResponse.scala"
    )
    val hits = scanViolations(mainRoot, allowlist, line => line.contains(".allocated"))
    assertEquals(hits, Nil, s"Unexpected .allocated usage in src/main/scala:\n${hits.mkString("\n")}")
  }

  test("no Deferred.unsafe in src/main/scala") {
    val hits = scanViolations(mainRoot, Set.empty, line => line.contains("Deferred.unsafe"))
    assertEquals(hits, Nil, s"Unexpected Deferred.unsafe usage in src/main/scala:\n${hits.mkString("\n")}")
  }

  test("no new asInstanceOf in src/main/scala") {
    val allowlist = Set(
      "lobster/remotes/Coalesce.scala",
      "lobster/config/toml.scala",
      "lobster/scanner/NonBlockingJsonScanner.scala",
      "lobster/WsSession.scala",
      "lobster/Telemetry.scala"
    )
    val hits = scanViolations(mainRoot, allowlist, line => line.contains("asInstanceOf"))
    assertEquals(hits, Nil, s"Unexpected asInstanceOf usage in src/main/scala:\n${hits.mkString("\n")}")
  }

  test("no 'must be' / 'must not' contract comments in src/main/scala/lobster/core") {
    val coreRoot = Paths.get("src/main/scala/lobster/core")
    val hits     = scalaFilesUnder(coreRoot).flatMap { path =>
      val rel = coreRoot.relativize(path).toString
      Files
        .readAllLines(path, UTF_8)
        .asScala
        .zipWithIndex
        .collect {
          case (line, idx) if line.toLowerCase.contains("must be") || line.toLowerCase.contains("must not") =>
            s"$rel:${idx + 1}: ${line.trim}"
        }
    }
    assertEquals(hits, Nil, s"Enforce contracts in code instead of comments:\n${hits.mkString("\n")}")
  }
