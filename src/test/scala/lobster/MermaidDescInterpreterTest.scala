package lobster

import cats.effect.IO
import scala.concurrent.duration.*

class MermaidDescInterpreterTest extends munit.CatsEffectSuite {

  val endpoint = RemoteDesc.Endpoint("http://localhost:8080", "")

  def sut(desc: RemoteDesc): IO[String] = Flowchart.apply(desc)
  test("can represent an endpoint") {
    val actual = sut(endpoint)
    assertIO(
      actual,
      """flowchart TD
        |id1[🌏 localhost:8080]""".stripMargin
    )
  }

  val circuitBreaker = RemoteDesc.CircuitBreaker(
    endpoint,
    maxFailures = 3,
    resetTimeout = 1.minute,
    maxResetTimeout = 2.minutes,
    openWhen = None
  )
  test("a circuit breaker that protects an endpoint") {
    val actual = sut(circuitBreaker)
    assertIO(
      actual,
      """flowchart TD
        |subgraph id1[Circuit Breaker]
        |  id2[🌏 localhost:8080]
        |end""".stripMargin
    )
  }

  test("a load balancer that balances on a single remote") {
    val loadBalancer = RemoteDesc.LoadBalancer(
      List(endpoint -> 100)
    )
    val actual = sut(loadBalancer)
    assertIO(
      actual,
      """flowchart TD
        |id1[Load Balancer]
        |id2[🌏 localhost:8080]
        |id1 <--100--> id2""".stripMargin
    )
  }

  test("a load balancer that balances with 2 remotes, one of the endpoint is used twice") {
    val loadBalancer = RemoteDesc.LoadBalancer(
      List(endpoint -> 24, circuitBreaker -> 76)
    )
    val actual = sut(loadBalancer)
    assertIO(
      actual,
      """flowchart TD
        |id1[Load Balancer]
        |id2[🌏 localhost:8080]
        |id1 <--24--> id2
        |subgraph id3[Circuit Breaker]
        |  id2[🌏 localhost:8080]
        |end
        |id1 <--76--> id3""".stripMargin
    )
  }

  test("map request") {
    val mapRequest = RemoteDesc.MapRequest(endpoint, identity)
    val actual     = sut(mapRequest)
    assertIO(
      actual,
      """flowchart TD
        |id1[💱]
        |id2[🌏 localhost:8080]
        |id1 --Request ➡ Request--> id2""".stripMargin
    )
  }

  test("map response") {
    val mapResponse = RemoteDesc.MapResponse(endpoint, identity)
    val actual      = sut(mapResponse)
    assertIO(
      actual,
      """flowchart TD
        |id1[💱]
        |id2[🌏 localhost:8080]
        |id2 --Response ➡ Response--> id1""".stripMargin
    )
  }

  test("tracer") {
    val tracer = RemoteDesc.Tracer(endpoint)
    val actual = sut(tracer)
    assertIO(
      actual,
      """flowchart TD
        |subgraph id1[🔍]
        |  id2[🌏 localhost:8080]
        |end""".stripMargin
    )
  }

  test("fallback") {
    val fallback = RemoteDesc.FallBack(endpoint, circuitBreaker)
    val actual   = sut(fallback)
    assertIO(
      actual,
      """flowchart TD
        |id1[Fallback]
        |id2[🌏 localhost:8080]
        |id1 <--Primary ✅--> id2
        |subgraph id3[Circuit Breaker]
        |  id2[🌏 localhost:8080]
        |end
        |id1 <--Fallback ⚠--> id3""".stripMargin
    )
  }

  test("method switch") {
    val switch = RemoteDesc.Switch(
      List("send_rawTransaction" -> RemoteDesc.Endpoint("http://mevprotection.com", "")),
      default = endpoint
    )
    val actual = sut(switch)
    assertIO(
      actual,
      """flowchart TD
        |id1[Method Switch]
        |id2[🌏 mevprotection.com]
        |id1 <--send_rawTransaction()--> id2
        |id3[🌏 localhost:8080]
        |id1 <--Default--> id3""".stripMargin
    )
  }
}
