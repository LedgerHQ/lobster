// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import lobster.desc.FrontendDesc
import lobster.desc.HealthCheckDesc
import lobster.desc.RemoteDesc
import lobster.desc.StoreStrategyDesc
import lobster.desc.TopologyDesc
import lobster.remotes.Cached
import lobster.remotes.Instrumented
import lobster.remotes.Layer
import org.http4s.Uri
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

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
  val interpreter          = new SimpleInterpreter(testMeter)

  def testCompile(
      root: RemoteDesc,
      refs: Map[String, RemoteDesc] = Map.empty
  )(test: Either[Throwable, Remote] => Unit): IO[Unit] =
    interpreter.runAndInstrument("test", root, refs).runA(Map.empty).attempt.use(result => IO(test(result)))

  test("Compile simple endpoint") {
    testCompile(RemoteDesc.FallBack("fallback", ep1, ep2)) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile endpoint with reference") {
    testCompile(
      root = RemoteDesc.FallBack("fallback", RemoteDesc.Ref("a"), RemoteDesc.Ref("b")),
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
        "c" -> RemoteDesc.FallBack("c", RemoteDesc.Ref("a"), RemoteDesc.Ref("b"))
      )
    ) { result =>
      assert(result.isRight, s"Expected Right but got: $result")
    }
  }

  test("Compile error: undefined in root") {
    testCompile(RemoteDesc.FallBack("fallback", RemoteDesc.Ref("a"), ep2)) { result =>
      assert(result.isLeft, s"Expected Left but got: $result")
      result match {
        case Left(ex) => assert(ex.getMessage.contains("Undefined reference: a"))
        case Right(_) => fail("Expected an error")
      }
    }
  }

  test("Compile error: undefined in refs") {
    testCompile(
      root = RemoteDesc.FallBack("fallback", RemoteDesc.Ref("a"), RemoteDesc.Ref("b")),
      refs = Map("a" -> ep1, "b" -> RemoteDesc.Ref("c"))
    ) { result =>
      assert(result.isLeft, s"Expected Left but got: $result")
      result match {
        case Left(ex) => assert(ex.getMessage.contains("Undefined reference: c"))
        case Right(_) => fail("Expected an error")
      }
    }
  }

  private def collectCaches(r: Remote): List[Cached] =
    val self = r match
      case c: Cached => List(c)
      case _         => Nil
    self ++ r.dependencies.values.toList.flatMap(collectCaches)

  test("Cache remotes that name the same Memory share it, across backends and frontends") {
    val topology = TopologyDesc(
      frontends = Map(
        "f1" -> FrontendDesc(
          httpPath = Some(Uri.Path.unsafeFromString("/f1")),
          wsPath = None,
          remote = RemoteDesc.Ref("cacheA")
        ),
        "f2" -> FrontendDesc(
          httpPath = Some(Uri.Path.unsafeFromString("/f2")),
          wsPath = None,
          remote = RemoteDesc.Ref("cacheB")
        )
      ),
      backends = Map(
        "ep1"    -> ep1,
        "ep2"    -> ep2,
        "mem"    -> RemoteDesc.Store("mem", StoreStrategyDesc.Memory(1024L)),
        "cacheA" -> RemoteDesc.Cache(RemoteDesc.Ref("ep1"), ttl = 10.seconds, name = "cache-a", RemoteDesc.Ref("mem")),
        "cacheB" -> RemoteDesc.Cache(RemoteDesc.Ref("ep2"), ttl = 60.seconds, name = "cache-b", RemoteDesc.Ref("mem"))
      )
    )

    MultiInterpreter(testMeter).runA(topology).use { resolved =>
      IO {
        val caches = resolved.http.values.toList.flatMap(f => collectCaches(f.remote))
        assertEquals(caches.size, 2)
        assert(caches.head.store eq caches(1).store, "Expected both caches to share one Store")
      }
    }
  }

  test("a Cache preserves wrappers and the name of the instrumented Store") {
    val topology = TopologyDesc(
      frontends = Map("f" -> FrontendDesc(Uri.Path.unsafeFromString("/"), RemoteDesc.Ref("local"))),
      backends = Map(
        "ep1"     -> ep1,
        "db"      -> RemoteDesc.Store("shared-memory", StoreStrategyDesc.Memory(1024L)),
        "db-safe" -> RemoteDesc.OutlierDetection("db-safe", RemoteDesc.Ref("db")),
        "shared"  -> RemoteDesc.Cache(RemoteDesc.Ref("ep1"), 1.hour, "shared", RemoteDesc.Ref("db-safe")),
        "local"   -> RemoteDesc.Cache(
          RemoteDesc.Ref("shared"),
          5.seconds,
          "local",
          RemoteDesc.Store("local-memory", StoreStrategyDesc.Memory(1024L))
        )
      )
    )
    MultiInterpreter(testMeter).runA(topology).use { resolved =>
      IO {
        val stores = resolved.http.values.toList.flatMap(f => collectCaches(f.remote)).map(_.store)
        assertEquals(stores.map(_.getClass.getSimpleName), List("Instrumented", "OutlierDetection"))
        val guarded = stores.flatMap(_.dependencies.get("guards"))
        assertEquals(
          (stores ++ guarded).collect { case db: Instrumented => (db.name, db.layer) },
          List(("local-memory", Layer.Store), ("shared-memory", Layer.Store))
        )
      }
    }
  }
}
