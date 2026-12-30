// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Port
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.desc.*
import org.http4s.HttpRoutes
import org.http4s.MediaType
import org.http4s.Method
import org.http4s.Request
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.`Content-Type`
import org.typelevel.otel4s.metrics.Meter
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit
import scala.concurrent.duration.*

/**
 * End-to-end HTTP integration tests exercising composed Lobster topologies across all major
 * remotes (Cache, Failover, FallBack, LoadBalancer, Switch, QueryParamSwitch,
 * MethodFilter, Rewrite, Deny, Backpressure, V1/V2 HttpEndpoint, exposeMetadata) under
 * fast/slow/mixed bursts, large multi-chunk EVM & Solana streams, and failing/cutting backends.
 */
class TopologyIntegrationTest extends munit.CatsEffectSuite:
  private val memory = RemoteDesc.Store("memory", StoreStrategyDesc.Memory(64L * 1024 * 1024))

  override val munitIOTimeout: Duration = 2.minutes

  private val portCounter = new AtomicInteger(14_400)

  private def nextPort(): Int = portCounter.getAndIncrement()

  private def startBackend(port: Int, routes: HttpRoutes[IO]): Resource[IO, Unit] =
    EmberServerBuilder
      .default[IO]
      .withPort(Port.fromInt(port).get)
      .withHttpApp(routes.orNotFound)
      .build
      .void

  private def withLobster(
      desc: LobsterDesc,
      backends: List[(Int, HttpRoutes[IO])],
      meter: Meter[IO] = Meter.noop[IO]
  ): Resource[IO, (Client[IO], Uri)] =
    for
      _       <- backends.traverse_((p, r) => startBackend(p, r))
      remotes <- MultiInterpreter(meter).runA(desc.remote)
      _       <- LobsterServer.multiEntrypoint(desc.host, desc.port, remotes, desc.parsing, meter)
      client  <- EmberClientBuilder.default[IO].withMaxTotal(200).withMaxPerKey(_ => 200).build
    yield (client, Uri.unsafeFromString(s"http://localhost:${desc.port.value}/"))

  private def awaitJoined(testkit: MetricsTestkit[IO], method: String): IO[Unit] =
    def loop: IO[Unit] =
      testkit.collectMetrics.flatMap { metrics =>
        val joined = MetricsProbe
          .counterPoints(metrics.toList, "lobster_remote_cache_hit_number")
          .exists(p =>
            p.attributes.get("method").contains(method) &&
              p.attributes.get("outcome").contains("coalesced") &&
              p.value >= 1L
          )
        if joined then IO.unit else IO.sleep(5.millis) *> loop
      }
    loop.timeout(5.seconds)

  private def postJson(client: Client[IO], uri: Uri, body: Json): IO[Json] =
    client
      .run(
        Request[IO](Method.POST, uri)
          .withEntity(body)
          .withContentType(`Content-Type`(MediaType.application.json))
      )
      .use { resp =>
        resp.bodyText.compile.string.flatMap { text =>
          io.circe.parser.parse(text) match
            case Right(j) => IO.pure(j)
            case Left(e)  =>
              IO.raiseError(
                new RuntimeException(
                  s"HTTP ${resp.status} headers=${resp.headers} req=${body.noSpaces} invalid JSON '$text': $e"
                )
              )
        }
      }

  private def rpcCall(id: Json, method: String, params: Json = Json.arr()): Json =
    Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "method" -> method.asJson, "params" -> params)

  private def okJsonResponse(body: String): Http4sResponse[IO] =
    Http4sResponse[IO](Status.Ok)
      .withBodyStream(Stream.chunk(Chunk.array(body.getBytes(UTF_8))))
      .withContentType(`Content-Type`(MediaType.application.json))

  test("a frontend reads a shared Store directly and never sends a miss upstream") {
    val backendPort = nextPort()
    val calls       = AtomicInteger(0)
    val routes      = HttpRoutes.of[IO] { case POST -> Root =>
      IO.delay {
        calls.incrementAndGet()
        okJsonResponse("""{"jsonrpc":"2.0","id":1,"result":"0x1"}""")
      }
    }
    val desc = LobsterDesc(
      port = Port.fromInt(nextPort()).get,
      remote = TopologyDesc(
        backends = Map(
          "node"   -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$backendPort"),
          "db"     -> memory,
          "cached" -> RemoteDesc.Cache(RemoteDesc.Ref("node"), 1.minute, "chain", RemoteDesc.Ref("db"))
        ),
        frontends = Map(
          "live"   -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("cached")),
          "replay" -> FrontendDesc(Uri.Path.unsafeFromString("/replay"), RemoteDesc.Ref("db"))
        )
      )
    )
    withLobster(desc, List(backendPort -> routes)).use { (client, uri) =>
      val replay = uri / "replay"
      for
        miss <- postJson(client, replay, rpcCall(0.asJson, "eth_chainId"))
        _    <- postJson(client, uri, rpcCall(1.asJson, "eth_chainId"))
        hit  <- postJson(client, replay, rpcCall(99.asJson, "eth_chainId"))
      yield
        assert(miss.hcursor.downField("error").succeeded)
        assertEquals(hit.hcursor.get[String]("result"), Right("0x1"))
        assertEquals(hit.hcursor.get[Int]("id"), Right(99))
        assertEquals(calls.get(), 1)
    }
  }

  test("a frontend can send store.put, reject malformed puts and replay the value with a new id") {
    val desc = LobsterDesc(
      port = Port.fromInt(nextPort()).get,
      remote = TopologyDesc(
        backends = Map("db" -> memory),
        frontends = Map("db" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("db")))
      )
    )
    val args = Json.arr("latest".asJson)
    val put  =
      Json.obj("method" -> "eth_call".asJson, "params" -> args, "result" -> "0x42".asJson, "ttlMs" -> 60000.asJson)
    withLobster(desc, Nil).use { (client, uri) =>
      for
        ack     <- postJson(client, uri, rpcCall("writer".asJson, "store.put", put))
        invalid <- postJson(client, uri, rpcCall(4.asJson, "store.put", put.mapObject(_.add("result", Json.Null))))
        noArgs  <- postJson(client, uri, rpcCall(5.asJson, "store.put", put.mapObject(_.add("params", Json.Null))))
        hit     <- postJson(client, uri, rpcCall(6.asJson, "eth_call", Json.Null))
        batch   <- postJson(client, uri, Json.arr(rpcCall(2.asJson, "store.put"), rpcCall(3.asJson, "eth_call", args)))
      yield
        assertEquals(ack.hcursor.get[String]("id"), Right("writer"))
        assertEquals(ack.hcursor.get[Boolean]("result"), Right(true))
        assertEquals(invalid.hcursor.downField("error").get[Int]("code"), Right(-32602))
        assertEquals(noArgs.hcursor.get[Boolean]("result"), Right(true))
        assertEquals(hit.hcursor.get[String]("result"), Right("0x42"))
        val replies = batch.asArray.get.map(r => r.hcursor.get[Int]("id").toOption.get -> r.hcursor).toMap
        assertEquals(replies(2).downField("error").get[Int]("code"), Right(-32602))
        assertEquals(replies(3).get[String]("result"), Right("0x42"))
    }
  }

  test("burst of 20 identical concurrent calls (num + escaped string IDs) returns each caller's exact id") {
    val backendPort = nextPort()
    val lobsterPort = Port.fromInt(nextPort()).get
    val adminPort   = Port.fromInt(nextPort()).get

    for
      calls   <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      routes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].flatMap { json =>
          val id = json.hcursor.downField("id").focus.getOrElse(1.asJson)
          calls.update(_ + 1) *> started.complete(()) *> release.get.as(
            okJsonResponse(s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"0xdeadbeef"}""")
          )
        }
      }
      desc = LobsterDesc(
        port = lobsterPort,
        adminPort = adminPort,
        remote = TopologyDesc(
          backends = Map(
            "node" -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$backendPort"),
            "coal" -> RemoteDesc.Cache(RemoteDesc.Ref("node"), 0.seconds, "coal", memory)
          ),
          frontends = Map("/" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("coal")))
        )
      )
      _ <- withLobster(desc, List(backendPort -> routes)).use { (client, uri) =>
        val ids = (1 to 10).map(_.asJson).toList ++
          (1 to 5).map(i => s"str-$i".asJson).toList ++
          List("a\"b\\c".asJson, "line1\nline2".asJson, "tab\there".asJson, "unicode-é".asJson, "empty".asJson)
        for
          leader    <- postJson(client, uri, rpcCall(ids.head, "eth_blockNumber")).start
          _         <- started.get
          followers <- ids.tail.traverse(id => postJson(client, uri, rpcCall(id, "eth_blockNumber")).start)
          _         <- IO.sleep(500.millis)
          _         <- release.complete(())
          results   <- (leader :: followers).traverse(_.joinWithNever)
          count     <- calls.get
        yield
          assert(count <= 5, s"expected 20 identical calls to collapse, got $count upstream calls")
          ids.zip(results).foreach { (expectedId, res) =>
            assertEquals(res.hcursor.downField("id").focus, Some(expectedId))
            assertEquals(res.hcursor.get[String]("result"), Right("0xdeadbeef"))
          }
      }
    yield ()
  }

  test("mixed burst: identical, distinct methods/params, reordered JSON keys, and batches") {
    val backendPort = nextPort()
    val lobsterPort = Port.fromInt(nextPort()).get
    val adminPort   = Port.fromInt(nextPort()).get

    for
      calls <- Ref.of[IO, Int](0)
      routes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].flatMap { json =>
          def answerOne(j: Json): Json =
            val id     = j.hcursor.downField("id").focus.getOrElse(0.asJson)
            val method = j.hcursor.get[String]("method").getOrElse("?")
            val p      = j.hcursor.downField("params").focus.map(_.noSpaces).getOrElse("")
            Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id, "result" -> s"$method:$p".asJson)

          calls.update(_ + 1) *> IO.sleep(40.millis).as {
            json.asArray match
              case Some(arr) => okJsonResponse(Json.fromValues(arr.map(answerOne)).noSpaces)
              case None      => okJsonResponse(answerOne(json).noSpaces)
          }
        }
      }
      desc = LobsterDesc(
        port = lobsterPort,
        adminPort = adminPort,
        remote = TopologyDesc(
          backends = Map(
            "node" -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$backendPort"),
            "coal" -> RemoteDesc.Cache(RemoteDesc.Ref("node"), 0.seconds, "coal", memory)
          ),
          frontends = Map("/" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("coal")))
        )
      )
      _ <- withLobster(desc, List(backendPort -> routes)).use { (client, uri) =>
        val pOrder1 = Json.obj("a" -> 1.asJson, "b" -> 2.asJson)
        val pOrder2 = Json.obj("b" -> 2.asJson, "a" -> 1.asJson)
        val batch   = Json.arr(rpcCall(100.asJson, "m_batch_1"), rpcCall(101.asJson, "m_batch_2"))

        val work = List(
          postJson(client, uri, rpcCall(1.asJson, "eth_call", pOrder1)).map(r => (1, r)),
          postJson(client, uri, rpcCall(2.asJson, "eth_call", pOrder2)).map(r => (2, r)),
          postJson(client, uri, rpcCall(3.asJson, "eth_call", pOrder1)).map(r => (3, r)),
          postJson(client, uri, rpcCall(4.asJson, "eth_getBalance", Json.arr("0x1".asJson))).map(r => (4, r)),
          postJson(client, uri, rpcCall(5.asJson, "eth_getBalance", Json.arr("0x2".asJson))).map(r => (5, r)),
          postJson(client, uri, batch).map(r => (99, r))
        )
        for
          results <- work.parSequence
          count   <- calls.get
        yield
          val byTag = results.toMap
          assert(count <= 4, s"expected coalescing on equivalent eth_call params, got $count calls")
          assertEquals(byTag(1).hcursor.get[Int]("id"), Right(1))
          assertEquals(byTag(2).hcursor.get[Int]("id"), Right(2))
          assertEquals(byTag(3).hcursor.get[Int]("id"), Right(3))
          assertEquals(byTag(4).hcursor.get[String]("result"), Right("""eth_getBalance:["0x1"]"""))
          assertEquals(byTag(5).hcursor.get[String]("result"), Right("""eth_getBalance:["0x2"]"""))
          val batchArr = byTag(99).asArray.get
          assertEquals(batchArr.size, 2)
          assertEquals(batchArr.map(_.hcursor.get[Int]("id").toOption.get).toSet, Set(100, 101))
      }
    yield ()
  }

  test("stack #1: Switch -> (Cache -> Failover, Deny) with exposeMetadata and heterogeneous batch") {
    val primaryPort   = nextPort()
    val secondaryPort = nextPort()
    val archivePort   = nextPort()
    val lobsterPort   = Port.fromInt(nextPort()).get
    val adminPort     = Port.fromInt(nextPort()).get

    for
      primaryCalls   <- Ref.of[IO, Int](0)
      secondaryCalls <- Ref.of[IO, Int](0)
      started        <- Deferred[IO, Unit]
      release        <- Deferred[IO, Unit]

      primaryRoutes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].flatMap { json =>
          val id = json.hcursor.downField("id").focus.getOrElse(1.asJson)
          primaryCalls
            .update(_ + 1)
            .as(
              okJsonResponse(
                s"""{"jsonrpc":"2.0","id":${id.noSpaces},"error":{"code":-32000,"message":"primary fail"}}"""
              )
            )
        }
      }
      secondaryRoutes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].flatMap { json =>
          val id = json.hcursor.downField("id").focus.getOrElse(1.asJson)
          secondaryCalls.update(_ + 1) *> started.complete(()) *> release.get.as(
            okJsonResponse(s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"from-secondary"}""")
          )
        }
      }
      archiveRoutes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].map { json =>
          val id = json.hcursor.downField("id").focus.getOrElse(1.asJson)
          okJsonResponse(s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"from-archive"}""")
        }
      }

      desc = LobsterDesc(
        port = lobsterPort,
        adminPort = adminPort,
        remote = TopologyDesc(
          backends = Map(
            "primary"   -> RemoteDesc.HttpEndpoint("primary", s"http://localhost:$primaryPort"),
            "secondary" -> RemoteDesc.HttpEndpoint("secondary", s"http://localhost:$secondaryPort"),
            "archive"   -> RemoteDesc.HttpEndpoint("archive", s"http://localhost:$archivePort"),
            "failover"  -> RemoteDesc.Failover("failover", RemoteDesc.Ref("primary"), RemoteDesc.Ref("secondary")),
            "cached"    -> RemoteDesc.Cache(RemoteDesc.Ref("failover"), 30.seconds, "cached", memory),
            "router"    -> RemoteDesc.Switch(
              name = "router",
              remotes = List(
                SwitchBranch(RpcMethod("getSlot"), RemoteDesc.Ref("cached")),
                SwitchBranch(RpcMethod("getBlock"), RemoteDesc.Ref("archive"))
              ),
              default = RemoteDesc.Deny("blocked")
            )
          ),
          frontends = Map(
            "/" -> FrontendDesc(
              httpPath = Some(Uri.Path.Root),
              remote = RemoteDesc.Ref("router"),
              exposeMetadata = true
            )
          )
        )
      )

      _ <- withLobster(
        desc,
        List(primaryPort -> primaryRoutes, secondaryPort -> secondaryRoutes, archivePort -> archiveRoutes)
      ).use { (client, uri) =>
        for
          // 1. Burst on getSlot -> primary errors -> Failover to secondary -> Cache
          f1 <- postJson(client, uri, rpcCall(1.asJson, "getSlot")).start
          _  <- started.get
          f2 <- postJson(client, uri, rpcCall(2.asJson, "getSlot")).start
          f3 <- postJson(client, uri, rpcCall("three".asJson, "getSlot")).start
          _  <- IO.sleep(60.millis)
          _  <- release.complete(())
          r1 <- f1.joinWithNever
          r2 <- f2.joinWithNever
          r3 <- f3.joinWithNever
          // 2. Subsequent call hits Cache without touching backends
          r4 <- postJson(client, uri, rpcCall(4.asJson, "getSlot"))
          // 3. Denied method rejected by Deny with -32601
          denied <- postJson(client, uri, rpcCall(5.asJson, "admin_shutdown"))
          // 4. Heterogeneous batch routed across cached getSlot + archive getBlock + denied method
          batch <- postJson(
            client,
            uri,
            Json.arr(
              rpcCall(10.asJson, "getSlot"),
              rpcCall(11.asJson, "getBlock"),
              rpcCall(12.asJson, "forbidden_method")
            )
          )
          pCount <- primaryCalls.get
          sCount <- secondaryCalls.get
        yield
          assertEquals(pCount, 1)
          assertEquals(sCount, 1)
          List((1.asJson, r1), (2.asJson, r2), ("three".asJson, r3), (4.asJson, r4)).foreach { (expId, res) =>
            assertEquals(res.hcursor.downField("id").focus, Some(expId))
            assertEquals(res.hcursor.get[String]("result"), Right("from-secondary"))
            assertEquals(
              res.hcursor.downField("__metadata").downField("__lobster_origin").as[String],
              Right("secondary")
            )
          }
          assertEquals(denied.hcursor.downField("error").get[Int]("code"), Right(-32601))
          val byId = batch.asArray.get.map(j => j.hcursor.get[Int]("id").toOption.get -> j).toMap
          assertEquals(byId(10).hcursor.get[String]("result"), Right("from-secondary"))
          assertEquals(byId(11).hcursor.get[String]("result"), Right("from-archive"))
          assertEquals(byId(12).hcursor.downField("error").get[Int]("code"), Right(-32601))
      }
    yield ()
  }

  test("stack #2: Cache -> QueryParamSwitch -> (LoadBalancer, FallBack over unhealthy node)") {
    val lbPort1     = nextPort()
    val lbPort2     = nextPort()
    val downPort    = nextPort()
    val backupPort  = nextPort()
    val lobsterPort = Port.fromInt(nextPort()).get
    val adminPort   = Port.fromInt(nextPort()).get

    def tagRoutes(tag: String, counter: Ref[IO, Int]): HttpRoutes[IO] =
      HttpRoutes.of[IO] {
        case GET -> Root / "health" => Ok()
        case req @ POST -> Root     =>
          req.as[Json].flatMap { json =>
            val id = json.hcursor.downField("id").focus.getOrElse(1.asJson)
            counter.update(_ + 1) *> IO
              .sleep(40.millis)
              .as(
                okJsonResponse(s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"$tag"}""")
              )
          }
      }

    val unhealthyRoutes = HttpRoutes.of[IO] { case _ => ServiceUnavailable() }

    for
      c1      <- Ref.of[IO, Int](0)
      c2      <- Ref.of[IO, Int](0)
      cBackup <- Ref.of[IO, Int](0)
      desc = LobsterDesc(
        port = lobsterPort,
        adminPort = adminPort,
        remote = TopologyDesc(
          backends = Map(
            "lb1"  -> RemoteDesc.HttpEndpoint("lb1", s"http://localhost:$lbPort1"),
            "lb2"  -> RemoteDesc.HttpEndpoint("lb2", s"http://localhost:$lbPort2"),
            "down" -> RemoteDesc.HttpEndpoint(
              "down",
              s"http://localhost:$downPort",
              healthDesc = HealthCheckDesc.AlwaysDisabled
            ),
            "backup" -> RemoteDesc.HttpEndpoint("backup", s"http://localhost:$backupPort"),
            "lb"     -> RemoteDesc.LoadBalancer(
              "lb",
              List(WeightedRemote(RemoteDesc.Ref("lb1"), 1), WeightedRemote(RemoteDesc.Ref("lb2"), 1))
            ),
            "fb"      -> RemoteDesc.FallBack("fb", RemoteDesc.Ref("down"), RemoteDesc.Ref("backup")),
            "qswitch" -> RemoteDesc.QueryParamSwitch(
              name = "qswitch",
              key = "route",
              remotes = List(
                QueryParamBranch("lb", RemoteDesc.Ref("lb")),
                QueryParamBranch("fb", RemoteDesc.Ref("fb"))
              ),
              default = RemoteDesc.Ref("lb")
            ),
            "coal" -> RemoteDesc.Cache(
              RemoteDesc.Ref("qswitch"),
              0.seconds,
              "coal",
              memory
            )
          ),
          frontends = Map("/" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("coal")))
        )
      )
      _ <- withLobster(
        desc,
        List(
          lbPort1    -> tagRoutes("LB1", c1),
          lbPort2    -> tagRoutes("LB2", c2),
          downPort   -> unhealthyRoutes,
          backupPort -> tagRoutes("BACKUP", cBackup)
        )
      ).use { (client, uri) =>
        val uriLb = uri.withQueryParam("route", "lb")
        val uriFb = uri.withQueryParam("route", "fb")
        for
          _       <- IO.sleep(250.millis) // allow periodic health check to mark `down` unhealthy
          results <- (
            (1 to 5).toList.map(i => postJson(client, uriLb, rpcCall(i.asJson, "getSlot")).map("LB" -> _)) ++
              (6 to 10).toList.map(i => postJson(client, uriFb, rpcCall(i.asJson, "getSlot")).map("FB" -> _))
          ).parSequence
          bCount <- cBackup.get
        yield
          assert(bCount <= 2, s"expected coalescing on fallback route, got $bCount")
          results.foreach {
            case ("LB", res) =>
              val r = res.hcursor.get[String]("result").toOption.get
              assert(r == "LB1" || r == "LB2", s"expected LB1/LB2, got $r")
            case ("FB", res) =>
              assertEquals(res.hcursor.get[String]("result"), Right("BACKUP"))
            case other => fail(s"unexpected $other")
          }
      }
    yield ()
  }

  test("stack #3: MethodFilter(Allow) -> Rewrite -> Backpressure -> Cache -> HttpEndpoint(V1)") {
    val btcPort     = nextPort()
    val lobsterPort = Port.fromInt(nextPort()).get
    val adminPort   = Port.fromInt(nextPort()).get

    for
      calls <- Ref.of[IO, Int](0)
      routes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].flatMap { json =>
          val id     = json.hcursor.downField("id").focus.getOrElse(1.asJson)
          val method = json.hcursor.get[String]("method").getOrElse("")
          calls.update(_ + 1) *> IO
            .sleep(40.millis)
            .as(
              // JSON-RPC V1 response (no "jsonrpc":"2.0" field)
              okJsonResponse(s"""{"result":"$method-ok","error":null,"id":${id.noSpaces}}""")
            )
        }
      }
      desc = LobsterDesc(
        port = lobsterPort,
        adminPort = adminPort,
        remote = TopologyDesc(
          backends = Map(
            "btc"  -> RemoteDesc.HttpEndpoint("btc", s"http://localhost:$btcPort", version = Version.V1),
            "coal" -> RemoteDesc.Cache(RemoteDesc.Ref("btc"), 0.seconds, "coal", memory),
            "bp"   -> RemoteDesc.Backpressure(
              RemoteDesc.Ref("coal"),
              BackpressureStrategyDesc.TokenBucket(capacity = 50, refresh = RefreshConfig(1.second)),
              "bp"
            ),
            "rw" -> RemoteDesc.Rewrite(
              "rw",
              RemoteDesc.Ref("bp"),
              Map(RpcMethod("block_height") -> RpcMethod("getblockcount"))
            ),
            "filter" -> RemoteDesc.MethodFilter(
              "filter",
              RemoteDesc.Ref("rw"),
              MethodFilterMode.Allow,
              List("block_height")
            )
          ),
          frontends = Map("/" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("filter")))
        )
      )
      _ <- withLobster(desc, List(btcPort -> routes)).use { (client, uri) =>
        for
          allowed  <- (1 to 6).toList.parTraverse(i => postJson(client, uri, rpcCall(i.asJson, "block_height")))
          rejected <- postJson(client, uri, rpcCall(99.asJson, "getwalletinfo"))
          count    <- calls.get
        yield
          assert(count <= 2, s"expected V1 calls to coalesce, got $count")
          allowed.zipWithIndex.foreach { (res, idx) =>
            assertEquals(res.hcursor.get[String]("jsonrpc"), Right("2.0"))
            assertEquals(res.hcursor.get[Int]("id"), Right(idx + 1))
            assertEquals(res.hcursor.get[String]("result"), Right("getblockcount-ok"))
          }
          assertEquals(rejected.hcursor.downField("error").get[Int]("code"), Right(-32601))
      }
    yield ()
  }

  test("large 192 KiB multi-chunk streaming responses (EVM id-first and Solana id-last) coalesce cleanly") {
    val backendPort = nextPort()
    val lobsterPort = Port.fromInt(nextPort()).get
    val adminPort   = Port.fromInt(nextPort()).get
    val bigPayload  = "z" * (192 * 1024)

    for
      calls <- Ref.of[IO, Int](0)
      routes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].flatMap { json =>
          val id     = json.hcursor.downField("id").focus.getOrElse(1.asJson)
          val method = json.hcursor.get[String]("method").getOrElse("evm")
          val raw    =
            if method == "evm" then s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"$bigPayload"}"""
            else s"""{"jsonrpc":"2.0","result":"$bigPayload","id":${id.noSpaces}}"""
          val bodyStream = Stream
            .emits(raw.getBytes(UTF_8).grouped(16 * 1024).map(Chunk.array).toVector)
            .flatMap(Stream.chunk)
          calls.update(_ + 1) *> IO
            .sleep(60.millis)
            .as(
              Http4sResponse[IO](Status.Ok)
                .withBodyStream(bodyStream)
                .withContentType(`Content-Type`(MediaType.application.json))
            )
        }
      }
      desc = LobsterDesc(
        port = lobsterPort,
        adminPort = adminPort,
        remote = TopologyDesc(
          backends = Map(
            "node" -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$backendPort"),
            "coal" -> RemoteDesc.Cache(RemoteDesc.Ref("node"), 0.seconds, "coal", memory)
          ),
          frontends = Map("/" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("coal")))
        )
      )
      _ <- withLobster(desc, List(backendPort -> routes)).use { (client, uri) =>
        for
          evmResults <- (1 to 8).toList.parTraverse(i => postJson(client, uri, rpcCall(i.asJson, "evm")))
          solResults <- (11 to 18).toList.parTraverse(i => postJson(client, uri, rpcCall(s"s-$i".asJson, "sol")))
          count      <- calls.get
        yield
          assert(count <= 4, s"expected coalesced large responses, got $count upstream calls")
          evmResults.zipWithIndex.foreach { (res, idx) =>
            assertEquals(res.hcursor.get[Int]("id"), Right(idx + 1))
            assertEquals(res.hcursor.get[String]("result"), Right(bigPayload))
          }
          solResults.zipWithIndex.foreach { (res, idx) =>
            assertEquals(res.hcursor.get[String]("id"), Right(s"s-${idx + 11}"))
            assertEquals(res.hcursor.get[String]("result"), Right(bigPayload))
          }
      }
    yield ()
  }

  test("chaos: HTTP 500, leader disconnect mid-flight, and mid-stream backend crash never hang or corrupt JSON") {
    val backendPort = nextPort()
    val lobsterPort = Port.fromInt(nextPort()).get
    val adminPort   = Port.fromInt(nextPort()).get

    for
      calls         <- Ref.of[IO, Int](0)
      flakyCalls    <- Ref.of[IO, Int](0)
      cancelMeCalls <- Ref.of[IO, Int](0)
      flakyStarted  <- Deferred[IO, Unit]
      flakyRelease  <- Deferred[IO, Unit]
      started       <- Deferred[IO, Unit]
      hangLeader    <- Deferred[IO, Unit]
      routes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].flatMap { json =>
          val id     = json.hcursor.downField("id").focus.getOrElse(1.asJson)
          val method = json.hcursor.get[String]("method").getOrElse("")
          calls.getAndUpdate(_ + 1).flatMap { n =>
            if method == "flaky" then
              flakyCalls.getAndUpdate(_ + 1).flatMap { fn =>
                if fn == 0 then
                  flakyStarted.complete(()) *> flakyRelease.get.as(Http4sResponse[IO](Status.InternalServerError))
                else IO.pure(okJsonResponse(s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"ok-$n"}"""))
              }
            else if method == "cancel_me" then
              cancelMeCalls.update(_ + 1) *> started.complete(()) *> hangLeader.get.as(
                okJsonResponse(s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"late"}""")
              )
            else if method == "cut_mid_stream" then
              val broken = Stream.chunk(Chunk.array("""{"jsonrpc":"2.0","id":1,"result":"partial""".getBytes(UTF_8))) ++
                Stream.raiseError[IO](new RuntimeException("backend rebooted mid-object"))
              IO.sleep(30.millis)
                .as(
                  Http4sResponse[IO](Status.Ok)
                    .withBodyStream(broken)
                    .withContentType(`Content-Type`(MediaType.application.json))
                )
            else IO.pure(okJsonResponse(s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":"ok-$n"}"""))
          }
        }
      }
      desc = LobsterDesc(
        port = lobsterPort,
        adminPort = adminPort,
        remote = TopologyDesc(
          backends = Map(
            "node" -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$backendPort", timeout = Some(1.second)),
            "coal" -> RemoteDesc.Cache(RemoteDesc.Ref("node"), 0.seconds, "coal", memory)
          ),
          frontends = Map("/" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("coal")))
        )
      )
      _ <- MetricsTestkit.inMemory[IO]().use { testkit =>
        for
          meter <- testkit.meterProvider.get("test")
          _     <- withLobster(desc, List(backendPort -> routes), meter).use { (client, uri) =>
            for
              // 1. Flaky backend: both concurrent callers get the 500 error (1 upstream call, not cached)
              fFlaky1    <- postJson(client, uri, rpcCall(1.asJson, "flaky")).start
              _          <- flakyStarted.get
              fFlaky2    <- postJson(client, uri, rpcCall(2.asJson, "flaky")).start
              _          <- awaitJoined(testkit, "flaky")
              _          <- flakyRelease.complete(())
              flakyRes   <- (fFlaky1.joinWithNever, fFlaky2.joinWithNever).mapN(List(_, _))
              flakyCount <- flakyCalls.get
              flakyAfter <- postJson(client, uri, rpcCall(3.asJson, "flaky"))
              // 2. Leader disconnects mid-flight: producer stays alive for attached follower
              fLeader   <- postJson(client, uri, rpcCall(10.asJson, "cancel_me")).start
              _         <- started.get
              fFollower <- postJson(client, uri, rpcCall(11.asJson, "cancel_me")).start
              _         <- awaitJoined(testkit, "cancel_me")
              _         <- fLeader.cancel.start
              _         <- IO.sleep(20.millis)
              _         <- hangLeader.complete(())
              rFollower <- fFollower.joinWithNever
              cmCount   <- cancelMeCalls.get
              // 3. Backend crashes mid-object: neither leader nor follower receives truncated valid JSON
              cutRes <- (1 to 4).toList
                .parTraverse(i => postJson(client, uri, rpcCall(i.asJson, "cut_mid_stream")).attempt)
              // 4. Proxy remains healthy for subsequent calls
              after <- postJson(client, uri, rpcCall(99.asJson, "healthy_after"))
            yield
              assertEquals(flakyCount, 1)
              assert(flakyRes.forall(_.hcursor.downField("error").succeeded), s"expected errors, got $flakyRes")
              assertEquals(flakyRes.map(_.hcursor.get[Int]("id")), List(Right(1), Right(2)))
              assert(flakyAfter.hcursor.downField("result").succeeded, s"expected uncached recovery, got $flakyAfter")
              assertEquals(cmCount, 1)
              assertEquals(rFollower.hcursor.get[Int]("id"), Right(11))
              assertEquals(rFollower.hcursor.get[String]("result"), Right("late"))
              assert(
                cutRes.forall(r => r.isLeft || r.exists(_.hcursor.downField("error").succeeded)),
                s"expected mid-stream cut to fail or return JSON-RPC error, got $cutRes"
              )
              assertEquals(after.hcursor.get[Int]("id"), Right(99))
          }
        yield ()
      }
    yield ()
  }

  test("sequential rapid-fire waves get fresh upstream results (no stale caching)") {
    val backendPort = nextPort()
    val lobsterPort = Port.fromInt(nextPort()).get
    val adminPort   = Port.fromInt(nextPort()).get

    for
      waveCounter <- Ref.of[IO, Int](0)
      routes = HttpRoutes.of[IO] { case req @ POST -> Root =>
        req.as[Json].flatMap { json =>
          val id = json.hcursor.downField("id").focus.getOrElse(1.asJson)
          waveCounter.updateAndGet(_ + 1).flatMap { n =>
            IO.sleep(25.millis).as(okJsonResponse(s"""{"jsonrpc":"2.0","id":${id.noSpaces},"result":$n}"""))
          }
        }
      }
      desc = LobsterDesc(
        port = lobsterPort,
        adminPort = adminPort,
        remote = TopologyDesc(
          backends = Map(
            "node" -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$backendPort"),
            "coal" -> RemoteDesc.Cache(RemoteDesc.Ref("node"), 0.seconds, "coal", memory)
          ),
          frontends = Map("/" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("coal")))
        )
      )
      _ <- withLobster(desc, List(backendPort -> routes)).use { (client, uri) =>
        for waveResults <- (1 to 5).toList.traverse { _ =>
            (1 to 10).toList.parTraverse(i => postJson(client, uri, rpcCall(i.asJson, "getSlot")))
          }
        yield
          val maxPerWave = waveResults.map(_.map(_.hcursor.get[Int]("result").toOption.get).max)
          assert(maxPerWave.zip(maxPerWave.tail).forall((a, b) => b > a), s"waves did not advance: $maxPerWave")
      }
    yield ()
  }
