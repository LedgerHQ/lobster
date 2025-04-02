package lobster.scripting

import fastparse.Parsed
import fastparse.Parsed.Failure
import fastparse.Parsed.Success
import lobster.HttpResponseFilter
import lobster.JrpcResponseFilter
import lobster.RemoteDesc

class RemoteDescParserTest extends munit.FunSuite {

  def assertSuccess[A](parser: String => Parsed[A])(input: String)(expected: A): Unit =
    parser(input) match
      case Success(value, _) => assertEquals(value, expected)
      case failure: Failure  => fail(failure.longMsg)

  test("Parsing HttpResponseFilter - StatusRange") {
    assertSuccess(lang.RemoteDescParser.parseHttpFilter) {
      "StatusRange(500,600)"
    } {
      HttpResponseFilter.StatusRange(500, 600)
    }
  }

  test("Parsing JrpcResponseFilter - IsError") {
    assertSuccess(lang.RemoteDescParser.parseJrpcFilter) {
      "IsError"
    } {
      JrpcResponseFilter.IsError
    }
  }

  test("Parsing JrpcResponseFilter - IsSuccess") {
    assertSuccess(lang.RemoteDescParser.parseJrpcFilter) {
      "IsSuccess"
    } {
      JrpcResponseFilter.IsSuccess
    }
  }

  test("Parsing JrpcResponseFilter - Not") {
    assertSuccess(lang.RemoteDescParser.parseJrpcFilter) {
      "Not(IsError)"
    } {
      JrpcResponseFilter.Not(JrpcResponseFilter.IsError)
    }
  }

  val clearEndpoint = RemoteDesc.Endpoint("http://localhost:8080", None)
  val authEndpoint  = RemoteDesc.Endpoint("http://localhost:8080", Some("token"))

  test("Parsing RemoteDesc - Endpoint without auth") {
    assertSuccess(lang.RemoteDescParser.parse) {
      """Endpoint { uri: "http://localhost:8080" }"""
    } {
      clearEndpoint
    }
  }

  test("Parsing RemoteDesc - Endpoint with auth") {
    assertSuccess(lang.RemoteDescParser.parse) {
      """Endpoint { 
        |  uri: "http://localhost:8080",
        |  auth: "token"
        |}
        |""".stripMargin
    } {
      authEndpoint
    }
  }
  test("Parsing RemoteDesc - Switch") {
    assertSuccess(lang.RemoteDescParser.parse) {
      """Switch {
        |  foo        -> Endpoint { uri: "http://localhost:8080" }
        |  foo_authed -> Endpoint { uri: "http://localhost:8080", auth: "token" }
        |  default    -> Endpoint { uri: "http://localhost:8080" }
        |}
        |""".stripMargin
    } {
      RemoteDesc.Switch(Seq("foo" -> clearEndpoint, "foo_auth" -> authEndpoint), clearEndpoint)
    }
  }

}
