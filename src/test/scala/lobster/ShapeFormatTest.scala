// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.literal.*
import lobster.ParserMode.Strict
import lobster.remotes.HttpRemote
import lobster.remotes.Switch
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.implicits.*

class ShapeFormatTest extends CatsEffectSuite {
  // Tests for ShapeFormat can be added here if needed
  import org.http4s.circe.CirceEntityDecoder.given
  import org.http4s.circe.CirceEntityEncoder.given

  val echoRoutes = HttpRoutes.of[IO]:
    case req @ POST -> Root =>
      def handle(req: Json): Json =
        val cursor = req.hcursor
        val id     = cursor.get[Int]("id").getOrElse(0)

        Json.obj("id" -> Json.fromInt(id), "result" -> req)

      val batch  = req.as[List[Json]].map(_.map(handle)).flatMap(Ok(_))
      val single = req.as[Json].map(handle).flatMap(Ok(_))
      batch.orElse(single)

  val echoClient = Client.fromHttpApp(echoRoutes.orNotFound)

  val echoRemote = HttpRemote(echoClient, uri = uri"http://zob.foo", true.pure, Version.V2, name = "echo")

  val echoServerRoutes = LobsterServer.branch(Frontend(echoRemote, None), Strict)

  val echoServerClient = Client.fromHttpApp(echoServerRoutes.orNotFound)

  test("shape format: single") {
    val request = Request[IO](method = Method.POST, uri = uri"/")
      .withEntity(json"""{"jsonrpc": "2.0", "id": 1, "method": "echo", "params": ["hello"]}""")

    echoServerClient.run(request).use { response =>
      response.as[Json].flatMap(json => IO(assert(json.isObject, "Must be an Object")))
    }
  }

  test("shape format: batch") {
    val request = Request[IO](method = Method.POST, uri = uri"/")
      .withEntity(json"""[
        {"jsonrpc": "2.0", "id": 1, "method": "echo", "params": ["hello"]},
        {"jsonrpc": "2.0", "id": 2, "method": "echo", "params": ["world"]},
        {"jsonrpc": "2.0", "id": 3, "method": "echo", "params": ["foo"]},
        {"jsonrpc": "2.0", "id": 4, "method": "echo", "params": ["bar"]}
      ]""")

    echoServerClient.run(request).use { response =>
      response.as[Json].flatMap { json =>
        IO(assert(json.isArray, "Must be an Array"))
          >> IO(assert(json.asArray.get.forall(_.isObject), "All elements must be objects"))
      }
    }
  }

  test("shape format: batch with length 1") {
    val request = Request[IO](method = Method.POST, uri = uri"/")
      .withEntity(json"""[
        {"jsonrpc": "2.0", "id": 1, "method": "echo", "params": ["hello"]}
      ]""")

    echoServerClient.run(request).use { response =>
      response.as[Json].flatMap { json =>
        IO(assert(json.isArray, "Must be an Array"))
          >> IO(assert(json.asArray.get.forall(_.isObject), "All elements must be objects"))
      }
    }
  }

  test("shape format: batch routed to two distinct remotes produces valid JSON array (BACK-11908)") {
    val remoteA = HttpRemote(echoClient, uri = uri"http://remote-a.foo", true.pure, Version.V2, name = "remoteA")
    val remoteB = HttpRemote(echoClient, uri = uri"http://remote-b.foo", true.pure, Version.V2, name = "remoteB")

    val switchRemote = Switch.method(
      IndexedSeq(RpcMethod("methodA") -> remoteA),
      remoteB,
      SwitchHealthMode.AlwaysEnabled
    )

    val switchRoutes = LobsterServer.branch(Frontend(switchRemote, None), Strict)
    val switchClient = Client.fromHttpApp(switchRoutes.orNotFound)

    val request = Request[IO](method = Method.POST, uri = uri"/")
      .withEntity(json"""[
        {"jsonrpc": "2.0", "id": 0, "method": "methodA", "params": []},
        {"jsonrpc": "2.0", "id": 1, "method": "methodB", "params": []}
      ]""")

    switchClient.run(request).use { response =>
      response.as[Json].flatMap { json =>
        IO(assert(json.isArray, s"Response must be a JSON array, got: $json"))
          >> IO(assertEquals(json.asArray.get.size, 2, "Array must have 2 elements"))
          >> IO(assert(json.asArray.get.forall(_.isObject), "All elements must be JSON objects"))
      }
    }
  }

  test("batch larger than 1000 items is rejected with 413 Payload Too Large (BACK-12543)") {
    val items = (1 to 1001).map { id =>
      json"""{"jsonrpc": "2.0", "id": $id, "method": "echo", "params": []}"""
    }
    val request = Request[IO](method = Method.POST, uri = uri"/")
      .withEntity(Json.arr(items*))

    echoServerClient.run(request).use { response =>
      IO(assertEquals(response.status, Status.PayloadTooLarge))
    }
  }

  test("batch of exactly 1000 items is accepted (BACK-12543)") {
    val items = (1 to 1000).map { id =>
      json"""{"jsonrpc": "2.0", "id": $id, "method": "echo", "params": []}"""
    }
    val request = Request[IO](method = Method.POST, uri = uri"/")
      .withEntity(Json.arr(items*))

    echoServerClient.run(request).use { response =>
      IO(assertEquals(response.status, Status.Ok))
    }
  }

  test("the batch size limit is configurable (BACK-12543)") {
    val customRoutes = LobsterServer.branch(Frontend(echoRemote, None), Strict, maxBatchSize = 2)
    val customClient = Client.fromHttpApp(customRoutes.orNotFound)

    val underLimit = Request[IO](method = Method.POST, uri = uri"/")
      .withEntity(json"""[
        {"jsonrpc": "2.0", "id": 1, "method": "echo", "params": []},
        {"jsonrpc": "2.0", "id": 2, "method": "echo", "params": []}
      ]""")
    val overLimit = Request[IO](method = Method.POST, uri = uri"/")
      .withEntity(json"""[
        {"jsonrpc": "2.0", "id": 1, "method": "echo", "params": []},
        {"jsonrpc": "2.0", "id": 2, "method": "echo", "params": []},
        {"jsonrpc": "2.0", "id": 3, "method": "echo", "params": []}
      ]""")

    customClient.run(underLimit).use(response => IO(assertEquals(response.status, Status.Ok))) *>
      customClient.run(overLimit).use(response => IO(assertEquals(response.status, Status.PayloadTooLarge)))
  }

}
