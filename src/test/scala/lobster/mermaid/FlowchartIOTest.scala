// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.mermaid

import cats.effect.IO
import lobster.Check
import lobster.Remote
import lobster.Version.V2
import lobster.remotes.*
import lobster.remotes.Layer.Backend
import org.http4s.HttpApp
import org.http4s.Uri
import org.http4s.client.Client

class FlowchartIOTest extends munit.CatsEffectSuite {
  def sut(remote: Remote): IO[String] = Flowchart.applyIO(remote)

  val noopClient: Client[IO] = Client.fromHttpApp(HttpApp.notFound)
  val uri: Uri               = Uri.unsafeFromString("http://localhost:8080")

  test("can represent an HttpRemote but no name found as it is not instrumented") {
    val httpRemote = HttpRemote(noopClient, uri, Check.always, V2, name = "")
    val expected   =
      """flowchart LR
        |id1[🌏 💚]""".stripMargin
    sut(httpRemote).map { actual =>
      assertEquals(actual, expected)
    }
  }

  test("can represent an Instrumented HttpRemote with name") {
    val httpRemote         = HttpRemote(noopClient, uri, Check.always, V2, name = "")
    val instrumentedRemote = Instrumented("MyRemote", Backend, lobster.Instruments.noop, httpRemote)
    val expected           =
      """flowchart LR
        |id1[🌏 MyRemote 💚]""".stripMargin

    sut(instrumentedRemote).map { actual =>
      assertEquals(actual, expected)
    }
  }

  test("can represent an Instrumented HttpRemote with name and unhealthy and the instrumented doesn't appear") {
    val httpRemote         = HttpRemote(noopClient, uri, Check.never, V2, name = "")
    val instrumentedRemote = Instrumented("MyRemote", Backend, lobster.Instruments.noop, httpRemote)
    val expected           =
      """flowchart LR
        |id1[🌏 MyRemote 💔]""".stripMargin

    sut(instrumentedRemote).map { actual =>
      assertEquals(actual, expected)
    }
  }

  test("can represent a loadbalancer with an unhealthy remote") {
    val healthyRemote =
      Instrumented(
        "HealthyRemote",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val unhealthyRemote =
      Instrumented(
        "UnhealthyRemote",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.never, V2, name = "")
      )
    for
      loadBalancer <- LoadBalancer.weightedRoundRobin(
        Map(
          healthyRemote   -> 1,
          unhealthyRemote -> 1
        )
      )
      actual <- sut(loadBalancer)
    yield {
      assert(actual.contains("id1[⚖️ Load Balancer 💚]"))
      assert(
        (actual.contains("id2[🌏 HealthyRemote 💚]") && actual.contains("id3[🌏 UnhealthyRemote 💔]"))
          || (actual.contains("id2[🌏 UnhealthyRemote 💔]") && actual.contains("id3[🌏 HealthyRemote 💚]"))
      )
      // Check relations allowing for zero-width space \u200B
      assert(actual.contains("id1 --50%--> id2") || actual.contains("id1 --50%\u200B--> id2"))
      assert(actual.contains("id1 --50%--> id3") || actual.contains("id1 --50%\u200B--> id3"))
    }
  }

  test("can represent a Fallback") {
    val primary =
      Instrumented(
        "Primary",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val secondary =
      Instrumented(
        "Secondary",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val fallback = new Fallback(primary, secondary)

    val expected =
      """flowchart LR
        |id1[🪂 Fallback 💚]
        |id2[🌏 Primary 💚]
        |id3[🌏 Secondary 💚]
        |id1 --Primary 1️⃣--> id2
        |id1 --Fallback ⚠--> id3""".stripMargin

    sut(fallback).map { actual =>
      assertEquals(actual, expected)
    }
  }

  test("can represent a Failover") {
    val primary =
      Instrumented(
        "Primary",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val secondary =
      Instrumented(
        "Secondary",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val failover = Failover(primary, secondary)

    val expected =
      """flowchart LR
        |id1[🔁 Jrpc Failover 💚]
        |id2[🌏 Primary 💚]
        |id3[🌏 Secondary 💚]
        |id1 --Primary 1️⃣--> id2
        |id1 --Secondary 2️⃣--> id3""".stripMargin

    sut(failover).map { actual =>
      assertEquals(actual, expected)
    }
  }

  test("can represent a MethodSwitch") {
    val ethCall =
      Instrumented(
        "EthCall",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val default =
      Instrumented(
        "Default",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val switch = new MethodSwitch(Map(lobster.RpcMethod("eth_call") -> ethCall), default, Check.always)

    val expected =
      """flowchart LR
        |id1[🔀 Method Switch 💚]
        |id2[🌏 EthCall 💚]
        |id3[🌏 Default 💚]
        |id1 --eth_call--> id2
        |id1 --default--> id3""".stripMargin

    sut(switch).map { actual =>
      assertEquals(actual, expected)
    }
  }

  test("can represent a Rewrite") {
    val parent =
      Instrumented(
        "Parent",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val rewrite = new Rewrite(parent, Map(lobster.RpcMethod("eth_call") -> lobster.RpcMethod("eth_call_v2")))

    val expected =
      """flowchart LR
        |id1[📝 Rewrite 💚]
        |id2[🌏 Parent 💚]
        |id1 --"eth_call => eth_call_v2"--> id2""".stripMargin

    sut(rewrite).map { actual =>
      assertEquals(actual, expected)
    }
  }

  test("can represent a complex configuration") {
    // Endpoints
    val erigonNodeN1 =
      Instrumented(
        "node-n1",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val erigonNodeN2 =
      Instrumented(
        "node-n2",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val gethNode = Instrumented(
      "atlas-eth-mainnet-node-geth-n1",
      Backend,
      lobster.Instruments.noop,
      HttpRemote(noopClient, uri, Check.always, V2, name = "")
    )
    val intNode =
      Instrumented(
        "int-node",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val quickNode =
      Instrumented(
        "quicknode",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val mevMerkleNode =
      Instrumented(
        "merkle",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )
    val mevBlinkNode =
      Instrumented(
        "blink",
        Backend,
        lobster.Instruments.noop,
        HttpRemote(noopClient, uri, Check.always, V2, name = "")
      )

    // erigonNodes LoadBalancer
    val erigonNodes = Instrumented(
      "erigonNodes",
      Backend,
      lobster.Instruments.noop,
      LoadBalancer.weightedRoundRobin(Map(erigonNodeN1 -> 1, erigonNodeN2 -> 1)).unsafeRunSync()
    )

    // erigonRewrite
    val erigonRewrite = Instrumented(
      "erigonRewrite",
      Backend,
      lobster.Instruments.noop,
      new Rewrite(
        erigonNodes,
        Map(
          lobster.RpcMethod("historical_debug_traceBlockByNumber") -> lobster.RpcMethod("debug_traceBlockByNumber"),
          lobster.RpcMethod("deb_node")                            -> lobster.RpcMethod("debug_trace")
        )
      )
    )

    // gethFallbackErigon
    val gethFallbackErigon =
      Instrumented("gethFallbackErigon", Backend, lobster.Instruments.noop, new Fallback(gethNode, erigonRewrite))

    // gethFallbackErigonFallbackIntNode
    val gethFallbackErigonFallbackIntNode = Instrumented(
      "gethFallbackErigonFallbackIntNode",
      Backend,
      lobster.Instruments.noop,
      new Fallback(gethFallbackErigon, intNode)
    )

    // gethFallbackErigonFallbackIntNodeFallbackQuickNode
    val gethFallbackErigonFallbackIntNodeFallbackQuickNode = Instrumented(
      "gethFallbackErigonFallbackIntNodeFallbackQuickNode",
      Backend,
      lobster.Instruments.noop,
      new Fallback(gethFallbackErigonFallbackIntNode, quickNode)
    )

    // mevPool LoadBalancer
    val mevPool = Instrumented(
      "mevPool",
      Backend,
      lobster.Instruments.noop,
      LoadBalancer.weightedRoundRobin(Map(mevBlinkNode -> 1, mevMerkleNode -> 1)).unsafeRunSync()
    )

    // mevPoolWithFallback
    val mevPoolWithFallback = Instrumented(
      "mevPoolWithFallback",
      Backend,
      lobster.Instruments.noop,
      new Fallback(mevPool, gethFallbackErigonFallbackIntNodeFallbackQuickNode)
    )

    // mevPoolWithRewrite
    val mevPoolWithRewrite = Instrumented(
      "mevPoolWithRewrite",
      Backend,
      lobster.Instruments.noop,
      new Rewrite(
        mevPoolWithFallback,
        Map(lobster.RpcMethod("ledger_sendMevProtectedTransaction") -> lobster.RpcMethod("eth_sendRawTransaction"))
      )
    )

    sut(mevPoolWithRewrite).map { actual =>
      // Check nodes
      assert(actual.contains("id1[📝 Rewrite mevPoolWithRewrite 💚]"))
      assert(actual.contains("id2[🪂 Fallback mevPoolWithFallback 💚]"))
      assert(actual.contains("id3[⚖️ Load Balancer mevPool 💚]"))
      assert(
        actual.contains("id4[🌏 blink 💚]") && actual.contains("id5[🌏 merkle 💚]")
          || actual.contains("id4[🌏 merkle 💚]") || actual.contains("id5[🌏 blink 💚]")
      )
      assert(actual.contains("id6[🪂 Fallback gethFallbackErigonFallbackIntNodeFallbackQuickNode 💚]"))
      assert(actual.contains("id7[🪂 Fallback gethFallbackErigonFallbackIntNode 💚]"))
      assert(actual.contains("id8[🪂 Fallback gethFallbackErigon 💚]"))
      assert(actual.contains("id9[🌏 atlas-eth-mainnet-node-geth-n1 💚]"))
      assert(actual.contains("id10[📝 Rewrite erigonRewrite 💚]"))
      assert(actual.contains("id11[⚖️ Load Balancer erigonNodes 💚]"))
      assert(
        (actual.contains("id12[🌏 node-n2 💚]") && actual.contains("id13[🌏 node-n1 💚]"))
          || (actual.contains("id12[🌏 node-n1 💚]") && actual.contains("id13[🌏 node-n2 💚]"))
      )
      assert(actual.contains("id14[🌏 int-node 💚]"))
      assert(actual.contains("id15[🌏 quicknode 💚]"))

      // Check relations
      assert(actual.contains("""id1 --"ledger_sendMevProtectedTransaction => eth_sendRawTransaction"--> id2"""))
      assert(actual.contains("id2 --Primary 1️⃣--> id3"))
      assert(actual.contains("id2 --Fallback ⚠--> id6"))
      assert(actual.contains("id3 --50%--> id4") || actual.contains("id3 --50%\u200B--> id4"))
      assert(actual.contains("id3 --50%--> id5") || actual.contains("id3 --50%\u200B--> id5"))
      assert(actual.contains("id6 --Primary 1️⃣--> id7"))
      assert(actual.contains("id6 --Fallback ⚠--> id15"))
      assert(actual.contains("id7 --Primary 1️⃣--> id8"))
      assert(actual.contains("id7 --Fallback ⚠--> id14"))
      assert(actual.contains("id8 --Primary 1️⃣--> id9"))
      assert(actual.contains("id8 --Fallback ⚠--> id10"))
      assert(
        actual.contains("""id10 --"historical_debug_traceBlockByNumber => debug_traceBlockByNumber"--> id11""")
      )
      assert(actual.contains("id11 --50%--> id12") || actual.contains("id11--50%\u200B--> id12"))
      assert(actual.contains("id11 --50%--> id13") || actual.contains("id11 --50%\u200B--> id13"))
    }
  }
}
