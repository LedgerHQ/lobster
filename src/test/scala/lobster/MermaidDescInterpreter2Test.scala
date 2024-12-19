package lobster

import scala.concurrent.duration.*

class MermaidDescInterpreter2Test extends munit.FunSuite {

  val endpoint = RemoteDesc.Endpoint("http://localhost:8080", "")

  test("can represent an endpoint") {
    val actual = MermaidDescInterpreter2.run(endpoint)
    assertEquals(actual, "id1[🌏 localhost:8080]")
  }

  val circuitBreaker = RemoteDesc.CircuitBreaker(endpoint, maxFailures = 3, resetTimeout = 1.minute, maxResetTimeout = 2.minutes, openWhen = None)
  test("a circuit breaker that protects an endpoint") {
    val actual = MermaidDescInterpreter2.run(circuitBreaker)
    assertEquals(actual,
      """id1[Circuit Breaker]
        |subgraph id1
        |  id2[🌏 localhost:8080]
        |end
        |""".stripMargin)
  }

  test("a load balancer that balances on a single remote") {
    val loadBalancer = RemoteDesc.LoadBalancer(
      List(endpoint -> 100)
    )
    val actual = MermaidDescInterpreter2.run(loadBalancer)
    assertEquals(actual,
      """id1[Load Balancer]
        |id2[🌏 localhost:8080]
        |id1 --100--> id2
        |""".stripMargin
    )
  }

  test("a load balancer that balances with 2 remotes, one of the endpoint is used twice") {
    val loadBalancer = RemoteDesc.LoadBalancer(
      List(endpoint -> 24, circuitBreaker -> 76)
    )
    val actual = MermaidDescInterpreter2.run(loadBalancer)
    assertEquals(actual,
      """id1[Load Balancer]
        |id2[🌏 localhost:8080]
        |id1 --24--> id2
        |id3[Circuit Breaker]
        |subgraph id3
        |  id2[🌏 localhost:8080]
        |end
        |id1 --76--> id3
        |""".stripMargin
    )
  }
}
