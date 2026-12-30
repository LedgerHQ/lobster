// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.effect.Resource
import com.comcast.ip4s.*
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.desc.*
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.Response
import org.http4s.Status
import org.http4s.Uri
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

// A node that stops in the middle of a response (a reboot, a load balancer that drains it).
class CutResponseTest extends munit.CatsEffectSuite {

  private val portNumber = AtomicInteger(11_700)

  // The node sends `body` with `status`, then breaks the connection.
  private def node(body: String, status: Status): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case POST -> Root =>
      IO.pure(
        Response[IO](status).withBodyStream(
          Stream.emits(body.getBytes("UTF-8")) ++ Stream.raiseError[IO](Exception("node reboot"))
        )
      )
    }

  private def stack(body: String, status: Status = Status.Ok): Resource[IO, (Client[IO], Int)] =
    val nodePort    = portNumber.getAndIncrement()
    val lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
    val topology    = TopologyDesc(
      backends = Map("node" -> RemoteDesc.HttpEndpoint("node", s"http://localhost:$nodePort")),
      frontends = Map("main" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("node")))
    )
    for
      _       <- Fixtures.serve(node(body, status), nodePort)
      remotes <- MultiInterpreter(Meter.noop[IO], CacheDesc(maxBytes = 1024L)).runA(topology)
      _       <- LobsterServer.multiEntrypoint(host"0.0.0.0", lobsterPort, remotes, ParserMode.Strict, Meter.noop[IO])
      client  <- EmberClientBuilder.default[IO].build
    yield (client, lobsterPort.value)

  // Lobster in front of `remote` directly, for the errors that the HTTP route itself recovers.
  private def stackWith(remote: Remote): Resource[IO, (Client[IO], Int)] =
    val lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
    val frontends   = ResolvedFrontends(Map(Uri.Path.Root -> Frontend(remote, None)), Map.empty)
    for
      _      <- LobsterServer.multiEntrypoint(host"0.0.0.0", lobsterPort, frontends, ParserMode.Strict, Meter.noop[IO])
      client <- EmberClientBuilder.default[IO].build
    yield (client, lobsterPort.value)

  // Answers the first request id, then fails before the next object.
  private object FailsAfterFirst extends Remote:
    def apply(req: RPCRequest): ResponseStream = TestStream:
      val first = req.body.values.head.id
      Stream(
        ResponseFrame.Header(Chunk.empty, IDContext.Pending),
        Fixtures.bodyEnd(s"""{"jsonrpc":"2.0","id":${first.show},"result":"0x1"}""".getBytes, first)
      ) ++
        Stream.raiseError[IO](Exception("remote failure"))
    def healthCheck: Check = Check.always

  private object FailsAtOnce extends Remote:
    def apply(req: RPCRequest): ResponseStream = TestStream(Stream.raiseError[IO](Exception("remote failure")))
    def healthCheck: Check                     = Check.always

  private def items(result: Either[Throwable, String]): Map[Int, Json] =
    val parsed = result.toOption.flatMap(io.circe.parser.parse(_).flatMap(_.as[List[Json]]).toOption)
    assert(parsed.isDefined, s"expected a valid JSON array, got: $result")
    parsed.get.flatMap(j => j.hcursor.get[Int]("id").toOption.map(_ -> j)).toMap

  private def post(client: Client[IO], port: Int, body: String): IO[Either[Throwable, String]] =
    client
      .run(
        Request[IO](Method.POST, Uri.unsafeFromString(s"http://localhost:$port/"))
          .withEntity(body)
          .withHeaders(org.http4s.headers.`Content-Type`(org.http4s.MediaType.application.json))
      )
      .use(_.bodyText.compile.string)
      .attempt
      // Outside `attempt`: a connection that hangs instead of being cut fails the test.
      .timeout(20.seconds)

  private val single = """{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":[]}"""
  private val batch  =
    """[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_getLogs","params":[]}]"""

  test("a response cut inside an object gives the client a network error, not invalid JSON") {
    stack("""{"jsonrpc":"2.0","id":1,"result":{"number":"0x1","transactions":[""").use { (client, port) =>
      post(client, port, single).map(result => assert(result.isLeft, s"expected a cut response, got: $result"))
    }
  }

  test("a batch cut inside an object gives the client a network error, not invalid JSON") {
    stack("""[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"result":[{"address":"0x""").use {
      (client, port) =>
        post(client, port, batch).map(result => assert(result.isLeft, s"expected a cut response, got: $result"))
    }
  }

  test("a batch cut between two objects keeps the answered ids and fails only the others, as valid JSON") {
    stack("""[{"jsonrpc":"2.0","id":1,"result":"0x1"},""").use { (client, port) =>
      post(client, port, batch).map { result =>
        val items = result.toOption.flatMap(io.circe.parser.parse(_).flatMap(_.as[List[Json]]).toOption)
        assert(items.isDefined, s"expected valid JSON, got: $result")
        val byId = items.get.flatMap(j => j.hcursor.get[Int]("id").toOption.map(_ -> j)).toMap
        assertEquals(byId.keySet, Set(1, 2), result)
        assertEquals(byId(1).hcursor.get[String]("result"), Right("0x1"))
        assertEquals(byId(2).hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.InternalError))
      }
    }
  }

  test("a non-2xx response cut inside a result object gives the client a network error") {
    stack("""{"jsonrpc":"2.0","id":1,"result":{"number":"0x1","transactions":[""", Status.ServiceUnavailable).use {
      (client, port) =>
        post(client, port, single).map(result => assert(result.isLeft, s"expected a cut response, got: $result"))
    }
  }

  // Once error.code is read, an error object streams like a result object: a cut inside it
  // gives the client a network error instead of invalid JSON.
  test("a non-2xx response cut inside a streaming error object gives the client a network error") {
    stack(
      """{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"overloaded","data":[""",
      Status.ServiceUnavailable
    ).use { (client, port) =>
      post(client, port, single).map(result => assert(result.isLeft, s"expected a cut response, got: $result"))
    }
  }

  // Before error.code is read, nothing is sent yet: a clean JSON error is still possible.
  test("a non-2xx response cut before error.code gives a clean JSON error") {
    stack("""{"jsonrpc":"2.0","id":1,"error":{""", Status.ServiceUnavailable).use { (client, port) =>
      post(client, port, single).map { result =>
        val json = result.toOption.flatMap(io.circe.parser.parse(_).toOption)
        assertEquals(json.flatMap(_.hcursor.get[Int]("id").toOption), Some(1), result)
        assert(json.exists(_.hcursor.downField("error").succeeded), result)
      }
    }
  }

  test("a non-2xx batch cut between objects keeps the answered ids and fails only the others") {
    stack("""[{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"overloaded"}},""", Status.InternalServerError)
      .use { (client, port) =>
        post(client, port, batch).map { result =>
          val byId = items(result)
          assertEquals(byId.keySet, Set(1, 2), result)
          assertEquals(byId(1).hcursor.downField("error").get[Int]("code"), Right(-32000))
          assertEquals(byId(2).hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.InternalError))
        }
      }
  }

  test("an error of the remote between objects answers each pending id once, with its own id") {
    stackWith(FailsAfterFirst).use { (client, port) =>
      post(client, port, batch).map { result =>
        val byId = items(result)
        assertEquals(byId.keySet, Set(1, 2), result)
        assertEquals(byId(1).hcursor.get[String]("result"), Right("0x1"))
        assertEquals(byId(2).hcursor.downField("error").get[Int]("code"), Right(JrpcErrors.InternalError))
      }
    }
  }

  test("recovery consumes one occurrence of a repeated ID per complete response") {
    val repeated = s"[$single,$single]"
    stackWith(FailsAfterFirst).use { (client, port) =>
      post(client, port, repeated).map { result =>
        val replies =
          result.toOption.flatMap(io.circe.parser.parse(_).flatMap(_.as[List[Json]]).toOption).getOrElse(Nil)
        assertEquals(replies.map(_.hcursor.get[Int]("id")), List(Right(1), Right(1)), result)
        assertEquals(replies.map(_.hcursor.downField("error").succeeded), List(false, true))
      }
    }
  }

  test("an error of the remote before any byte answers the request with its own id") {
    stackWith(FailsAtOnce).use { (client, port) =>
      post(client, port, single).map { result =>
        val json = result.toOption.flatMap(io.circe.parser.parse(_).toOption)
        assertEquals(json.flatMap(_.hcursor.get[Int]("id").toOption), Some(1), result)
        assertEquals(
          json.flatMap(_.hcursor.downField("error").get[Int]("code").toOption),
          Some(JrpcErrors.InternalError)
        )
      }
    }
  }

  test("an error of the remote after every id is answered adds nothing") {
    stackWith(FailsAfterFirst).use { (client, port) =>
      post(client, port, single).map { result =>
        val json = result.toOption.flatMap(io.circe.parser.parse(_).toOption)
        assertEquals(json.flatMap(_.hcursor.get[String]("result").toOption), Some("0x1"), result)
      }
    }
  }
}
