package lobster.mermaid

import lobster.HealthCheckDesc
import lobster.JrpcResponseFilter
import lobster.RemoteDesc
import lobster.scripting.dsl.trace

class FlowchartTest extends munit.CatsEffectSuite {

  val endpoint = RemoteDesc.Endpoint("localhost:8080", "http://localhost:8080", None, HealthCheckDesc.AlwaysEnabled)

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
      List(endpoint -> 100)
    )
    val actual = sut(loadBalancer)
    assertEquals(
      actual,
      """flowchart LR
        |id1[Load Balancer ⚖️]
        |id2[🌏 localhost:8080]
        |id1 --100--> id2""".stripMargin
    )
  }

  test("a load balancer that balances with 2 remotes, one of the endpoint is used twice") {
    val loadBalancer = RemoteDesc.LoadBalancer(
      List(endpoint -> 24, endpoint.trace -> 76)
    )
    val actual = sut(loadBalancer)
    assertEquals(
      actual,
      """flowchart LR
        |id1[Load Balancer ⚖️]
        |id2[🌏 localhost:8080]
        |subgraph id3[🔍]
        |  id2
        |end
        |id1 --24--> id2
        |id1 --76--> id3""".stripMargin
    )
  }

  test("tracer") {
    val tracer = RemoteDesc.Tracer(endpoint)
    val actual = sut(tracer)
    assertEquals(
      actual,
      """flowchart LR
        |id1[🌏 localhost:8080]
        |subgraph id2[🔍]
        |  id1
        |end""".stripMargin
    )
  }

  test("rewrite") {
    val rewrite = RemoteDesc.Rewrite(endpoint, Map("foo" -> "bar"))
    val actual  = sut(rewrite)
    assertEquals(
      actual,
      """flowchart LR
        |id1[🌏 localhost:8080]
        |id2[Rewrite 📝]
        |id2 --foo = bar--> id1""".stripMargin
    )
  }

  test("fallback") {
    val fallback = RemoteDesc.FallBack(endpoint, endpoint.trace)
    val actual   = sut(fallback)
    assertEquals(
      actual,
      """flowchart LR
        |id1[Fallback 🪂]
        |id2[🌏 localhost:8080]
        |subgraph id3[🔍]
        |  id2
        |end
        |id1 --Primary ✅--> id2
        |id1 --Fallback ⚠--> id3""".stripMargin
    )
  }

  test("jrpcFailover") {
    val jrpcFailover = RemoteDesc.JrpcFailover(endpoint, endpoint.trace, JrpcResponseFilter.IsError)
    val actual       = sut(jrpcFailover)
    assertEquals(
      actual,
      """flowchart LR
        |id1[JrpcFailover 🔁]
        |id2[🌏 localhost:8080]
        |subgraph id3[🔍]
        |  id2
        |end
        |id1 --Primary ✅--> id2
        |id1 --Secondary ⚠--> id3""".stripMargin
    )
  }

  test("method switch") {
    val switch = RemoteDesc.Switch(
      List(
        "send_rawTransaction" -> RemoteDesc
          .Endpoint("mevprotection.com", "http://mevprotection.com", None, HealthCheckDesc.AlwaysEnabled)
      ),
      default = endpoint
    )
    val actual = sut(switch)
    assertEquals(
      actual,
      """flowchart LR
        |id1[Method Switch 🔀]
        |id2[🌏 mevprotection.com]
        |id3[🌏 localhost:8080]
        |id1 --send_rawTransaction()--> id2
        |id1 --Default()--> id3""".stripMargin
    )
  }
}
