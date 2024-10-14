package lobster.config

import lobster.RemoteDesc
import lobster.RemoteDesc.*
import scala.io.Source

class RemoteDescConfigTest extends munit.FunSuite {
  test("endpoint") {
    val conf = Source.fromResource("endpoint.lob").mkString
    println(conf)
    Sexpr.decode[RemoteDesc](conf) match
      case Right(desc) => assertEquals(desc, RemoteDesc.Endpoint("https://foo.com", ""))
      case Left(err)   => fail(err.toString)
  }

  test("fallback") {
    val conf = Source.fromResource("fallback.lob").mkString
    println(conf)
    Sexpr.decode[RemoteDesc](conf) match
      case Right(desc) =>
        assertEquals(
          desc,
          FallBack(
            primary = Endpoint("https://foo1.com", ""),
            fallback = Endpoint("https://foo2.com", "")
          )
        )
      case Left(err) => fail(err.toString)
  }
}
