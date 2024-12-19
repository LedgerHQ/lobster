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
      """subgraph id1 [Circuit Breaker]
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
}
