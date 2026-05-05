// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import lobster.cache.ResponseCache
import lobster.desc.CacheDesc
import lobster.desc.HealthCheckDesc
import lobster.desc.RemoteDesc
import lobster.desc.TopologyDesc
import org.typelevel.otel4s.metrics.Meter

class FlatInterpreterTest extends munit.CatsEffectSuite {

  val ep1: RemoteDesc.Endpoint =
    RemoteDesc.Endpoint(
      name = "ep1",
      uri = "http://localhost:8332",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = lobster.Version.V2
    )

  val ep2: RemoteDesc.Endpoint =
    RemoteDesc.Endpoint(
      name = "ep2",
      uri = "http://localhost:8333",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = lobster.Version.V2
    )

  // Create a no-op meter for testing
  val testMeter: Meter[IO] = Meter.noop[IO]
  val testCache            = ResponseCache.make(CacheDesc(maxBytes = 1024L))
  val interpreter          = new SimpleInterpreter(testMeter, testCache)

  def testCompile(topology: TopologyDesc.Simple)(test: Either[Throwable, Remote] => Unit): IO[Unit] =
    interpreter.runA("test", topology).attempt.use(result => IO(test(result)))

  test("Compile simple endpoint") {
    val topology = TopologyDesc.Simple(
      Map.empty,
      RemoteDesc.FallBack(ep1, ep2)
    )

    testCompile(topology.asInstanceOf) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile endpoint with reference") {
    val topology = TopologyDesc.Simple(
      Map("a" -> ep1, "b" -> ep2),
      RemoteDesc.FallBack(RemoteDesc.Ref("a"), RemoteDesc.Ref("b"))
    )

    testCompile(topology.asInstanceOf) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile endpoint with reference within reference") {
    val topology = TopologyDesc.Simple(
      Map(
        "a" -> ep1,
        "b" -> ep2,
        "c" -> RemoteDesc.FallBack(RemoteDesc.Ref("a"), RemoteDesc.Ref("b"))
      ),
      RemoteDesc.Ref("c")
    )

    testCompile(topology.asInstanceOf) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile error: undefined in root") {
    val topology = TopologyDesc.Simple(
      Map.empty,
      RemoteDesc.FallBack(RemoteDesc.Ref("a"), ep2)
    )

    testCompile(topology.asInstanceOf) { result =>
      assert(result.isLeft, s"Expected Left but got: $result")
      result match {
        case Left(ex) => assert(ex.getMessage.contains("Undefined reference: a"))
        case Right(_) => fail("Expected an error")
      }
    }
  }

  test("Compile error: undefined in refs") {
    val topology = TopologyDesc.Simple(
      Map("a" -> ep1, "b" -> RemoteDesc.Ref("c")),
      RemoteDesc.FallBack(RemoteDesc.Ref("a"), RemoteDesc.Ref("b"))
    )

    testCompile(topology.asInstanceOf) { result =>
      assert(result.isLeft, s"Expected Left but got: $result")
      result match {
        case Left(ex) => assert(ex.getMessage.contains("Undefined reference: c"))
        case Right(_) => fail("Expected an error")
      }
    }
  }
}
