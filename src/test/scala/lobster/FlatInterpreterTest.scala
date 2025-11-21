package lobster

import cats.effect.IO
import lobster.desc.FlatRemoteDesc
import lobster.desc.HealthCheckDesc
import lobster.desc.TopologyDesc
import org.typelevel.otel4s.metrics.Meter

class FlatInterpreterTest extends munit.CatsEffectSuite {

  val ep1: FlatRemoteDesc.Endpoint =
    FlatRemoteDesc.Endpoint(
      name = "ep1",
      uri = "http://localhost:8332",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = lobster.Version.V2
    )

  val ep2: FlatRemoteDesc.Endpoint =
    FlatRemoteDesc.Endpoint(
      name = "ep2",
      uri = "http://localhost:8333",
      path = "",
      authToken = "",
      healthDesc = HealthCheckDesc.AlwaysEnabled,
      version = lobster.Version.V2
    )

  // Create a no-op meter for testing
  val testMeter: Meter[IO] = Meter.noop[IO]
  val interpreter          = new FlatInterpreter(testMeter)

  def testCompile(topology: TopologyDesc)(test: Either[Throwable, Remote] => Unit): IO[Unit] =
    interpreter
      .runA(topology.root, topology.refs)
      .attempt
      .use(result => IO(test(result)))

  test("Compile simple endpoint") {
    val topology = TopologyDesc(
      Map.empty,
      FlatRemoteDesc.FallBack(ep1, ep2)
    )

    testCompile(topology) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile endpoint with reference") {
    val topology = TopologyDesc(
      Map("a" -> ep1, "b" -> ep2),
      FlatRemoteDesc.FallBack(FlatRemoteDesc.Ref("a"), FlatRemoteDesc.Ref("b"))
    )

    testCompile(topology) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile endpoint with reference within reference") {
    val topology = TopologyDesc(
      Map(
        "a" -> ep1,
        "b" -> ep2,
        "c" -> FlatRemoteDesc.FallBack(FlatRemoteDesc.Ref("a"), FlatRemoteDesc.Ref("b"))
      ),
      FlatRemoteDesc.Ref("c")
    )

    testCompile(topology) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile error: undefined in root") {
    val topology = TopologyDesc(
      Map.empty,
      FlatRemoteDesc.FallBack(FlatRemoteDesc.Ref("a"), ep2)
    )

    testCompile(topology) { result =>
      assert(result.isLeft, s"Expected Left but got: $result")
      result match {
        case Left(ex) => assert(ex.getMessage.contains("Undefined reference: a"))
        case Right(_) => fail("Expected an error")
      }
    }
  }

  test("Compile error: undefined in refs") {
    val topology = TopologyDesc(
      Map("a" -> ep1, "b" -> FlatRemoteDesc.Ref("c")),
      FlatRemoteDesc.FallBack(FlatRemoteDesc.Ref("a"), FlatRemoteDesc.Ref("b"))
    )

    testCompile(topology) { result =>
      assert(result.isLeft, s"Expected Left but got: $result")
      result match {
        case Left(ex) => assert(ex.getMessage.contains("Undefined reference: c"))
        case Right(_) => fail("Expected an error")
      }
    }
  }
}
