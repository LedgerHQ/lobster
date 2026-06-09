// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import lobster.cache.ResponseCache
import lobster.desc.CacheDesc
import lobster.desc.HealthCheckDesc
import lobster.desc.RemoteDesc
import org.typelevel.otel4s.metrics.Meter

class FlatInterpreterTest extends munit.CatsEffectSuite {

  val ep1: RemoteDesc.HttpEndpoint =
    RemoteDesc.HttpEndpoint(
      name = "ep1",
      uri = "http://localhost:8332",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = lobster.Version.V2
    )

  val ep2: RemoteDesc.HttpEndpoint =
    RemoteDesc.HttpEndpoint(
      name = "ep2",
      uri = "http://localhost:8333",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = lobster.Version.V2
    )

  val testMeter: Meter[IO] = Meter.noop[IO]
  val testCache            = ResponseCache.make(CacheDesc(maxBytes = 1024L))
  val interpreter          = new SimpleInterpreter(testMeter, testCache)

  def testCompile(
      root: RemoteDesc,
      refs: Map[String, RemoteDesc] = Map.empty
  )(test: Either[Throwable, Remote] => Unit): IO[Unit] =
    interpreter.runAndInstrument("test", root, refs).runA(Map.empty).attempt.use(result => IO(test(result)))

  test("Compile simple endpoint") {
    testCompile(RemoteDesc.FallBack(ep1, ep2)) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile endpoint with reference") {
    testCompile(
      root = RemoteDesc.FallBack(RemoteDesc.Ref("a"), RemoteDesc.Ref("b")),
      refs = Map("a" -> ep1, "b" -> ep2)
    ) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile endpoint with reference within reference") {
    testCompile(
      root = RemoteDesc.Ref("c"),
      refs = Map(
        "a" -> ep1,
        "b" -> ep2,
        "c" -> RemoteDesc.FallBack(RemoteDesc.Ref("a"), RemoteDesc.Ref("b"))
      )
    ) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile error: undefined in root") {
    testCompile(RemoteDesc.FallBack(RemoteDesc.Ref("a"), ep2)) { result =>
      assert(result.isLeft, s"Expected Left but got: $result")
      result match {
        case Left(ex) => assert(ex.getMessage.contains("Undefined reference: a"))
        case Right(_) => fail("Expected an error")
      }
    }
  }

  test("Compile error: undefined in refs") {
    testCompile(
      root = RemoteDesc.FallBack(RemoteDesc.Ref("a"), RemoteDesc.Ref("b")),
      refs = Map("a" -> ep1, "b" -> RemoteDesc.Ref("c"))
    ) { result =>
      assert(result.isLeft, s"Expected Left but got: $result")
      result match {
        case Left(ex) => assert(ex.getMessage.contains("Undefined reference: c"))
        case Right(_) => fail("Expected an error")
      }
    }
  }
}
