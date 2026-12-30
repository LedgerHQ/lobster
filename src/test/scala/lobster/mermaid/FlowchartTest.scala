// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.mermaid

import lobster.RpcMethod
import lobster.desc.*

class FlowchartTest extends munit.CatsEffectSuite {

  val endpoint =
    RemoteDesc.HttpEndpoint(
      "localhost:8080",
      "http://localhost:8080"
    )

  def sut(desc: RemoteDesc): String = Flowchart(desc)
  test("can represent an endpoint") {
    val actual = sut(endpoint)
    assertEquals(
      actual,
      """flowchart LR
        |id1[🌏 localhost:8080]""".stripMargin
    )
  }

  test("a load balancer that balances on a single remote") {
    val loadBalancer = RemoteDesc.LoadBalancer(
      "pool",
      List(WeightedRemote(endpoint, 100))
    )
    val actual = sut(loadBalancer)
    assertEquals(
      actual,
      """flowchart LR
        |id1[Load Balancer ⚖️ pool]
        |id2[🌏 localhost:8080]
        |id1 --100.0%--> id2""".stripMargin
    )
  }

  test("a load balancer that balances with 2 remotes, one of the endpoint is used twice") {
    val loadBalancer = RemoteDesc.LoadBalancer(
      "pool",
      List(
        WeightedRemote(endpoint, 24),
        WeightedRemote(RemoteDesc.Rewrite("alias", endpoint, Map(RpcMethod("a") -> RpcMethod("b"))), 76)
      )
    )
    val actual = sut(loadBalancer)
    assertEquals(
      actual,
      """flowchart LR
        |id1[Load Balancer ⚖️ pool]
        |id2[🌏 localhost:8080]
        |id3[Rewrite 📝 alias]
        |id1 --24.0%--> id2
        |id3 --a = b--> id2
        |id1 --76.0%--> id3""".stripMargin
    )
  }

  test("rewrite") {
    val rewrite = RemoteDesc.Rewrite("alias", endpoint, Map(RpcMethod("foo") -> RpcMethod("bar")))
    val actual  = sut(rewrite)
    assertEquals(
      actual,
      """flowchart LR
        |id1[🌏 localhost:8080]
        |id2[Rewrite 📝 alias]
        |id2 --foo = bar--> id1""".stripMargin
    )
  }

  test("fallback") {
    val fallback =
      RemoteDesc.FallBack(
        "resilient",
        endpoint,
        RemoteDesc.Rewrite("alias", endpoint, Map(RpcMethod("foo") -> RpcMethod("bar")))
      )
    val actual = sut(fallback)
    assertEquals(
      actual,
      """flowchart LR
        |id1[Fallback 🪂 resilient]
        |id2[🌏 localhost:8080]
        |id3[Rewrite 📝 alias]
        |id1 --Primary ✅--> id2
        |id3 --foo = bar--> id2
        |id1 --Fallback ⚠--> id3""".stripMargin
    )
  }

  test("jrpcFailover") {
    val jrpcFailover =
      RemoteDesc.Failover(
        "resilient",
        endpoint,
        RemoteDesc.Rewrite("alias", endpoint, Map(RpcMethod("foo") -> RpcMethod("bar")))
      )
    val actual = sut(jrpcFailover)
    assertEquals(
      actual,
      """flowchart LR
        |id1[JrpcFailover 🔁 resilient]
        |id2[🌏 localhost:8080]
        |id3[Rewrite 📝 alias]
        |id1 --Primary ✅--> id2
        |id3 --foo = bar--> id2
        |id1 --Secondary ⚠--> id3""".stripMargin
    )
  }

  test("method switch") {
    val switch = RemoteDesc.Switch(
      "router",
      List(
        SwitchBranch(
          lobster.RpcMethod("send_rawTransaction"),
          RemoteDesc
            .HttpEndpoint(
              "mevprotection.com",
              "http://mevprotection.com"
            )
        )
      ),
      default = endpoint
    )
    val actual = sut(switch)
    assertEquals(
      actual,
      """flowchart LR
        |id1[Method Switch 🔀 router]
        |id2[🌏 mevprotection.com]
        |id3[🌏 localhost:8080]
        |id1 --send_rawTransaction()--> id2
        |id1 --Default()--> id3""".stripMargin
    )
  }

  test("method switch quotes node labels containing parentheses") {
    val switch = RemoteDesc.Switch("router(1)", List.empty, default = RemoteDesc.Ref("node(2)"))
    assertEquals(
      sut(switch),
      """flowchart LR
        |id1["Method Switch 🔀 router(1)"]
        |id2[["Ref: node(2)"]]
        |id1 --Default()--> id2""".stripMargin
    )
  }

  test("param switch quotes and escapes special characters in descriptor diagram") {
    val branchEndpoint = RemoteDesc.HttpEndpoint("branch.com", "http://branch.com")
    val paramSwitch    = RemoteDesc.ParamSwitch(
      name = "router[1]",
      path = "$[1].commitment",
      remotes = List(
        ParamBranch("a-->b", branchEndpoint),
        ParamBranch("""a"b|c""", branchEndpoint)
      ),
      default = endpoint
    )
    val actual = sut(paramSwitch)
    assertEquals(
      actual,
      """flowchart LR
        |id1["Param Switch 🔀 router[1]"]
        |id2[🌏 branch.com]
        |id3[🌏 localhost:8080]
        |id1 --"$[1].commitment=a-->b"--> id2
        |id1 --"$[1].commitment=a&quot;b|c"--> id2
        |id1 --Default--> id3""".stripMargin
    )
  }

  test("param switch quotes and escapes special characters in live diagram") {
    import lobster.Fixtures.RemoteMock
    import lobster.SwitchHealthMode
    import lobster.remotes.Switch

    val branch      = RemoteMock(1, false)
    val default     = RemoteMock(2, false)
    val paramSwitch = Switch
      .param(
        "$[1].commitment",
        Map("a-->b" -> branch, """a"b|c""" -> branch),
        default,
        SwitchHealthMode.AlwaysEnabled
      )
      .fold(err => fail(err), identity)

    Flowchart.applyIO(paramSwitch).map { actual =>
      assert(actual.contains("""--"$[1].commitment=a-->b"-->"""), actual)
      assert(actual.contains("""--"$[1].commitment=a&quot;b|c"-->"""), actual)
    }
  }
}
