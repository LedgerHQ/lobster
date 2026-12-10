// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.syntax.all.*
import com.comcast.ip4s.Port
import io.circe.Json
import io.circe.syntax.*
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.circe.given
import lobster.desc.*
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.ember.client.EmberClientBuilder
import scala.concurrent.duration.*

class ProxyIntegrationTest extends munit.CatsEffectSuite {
  private val portNumber: AtomicInteger = AtomicInteger(10_100)
  private val resultOk                  = Some("ok".asJson)
  private val resultKo                  = Some(JrpcError(-32603, "Internal error", None))
  private def proxy(portNumber: Int)    =
    TopologyDesc(
      backends = Map(
        "node" -> RemoteDesc.HttpEndpoint(
          "localhost",
          s"http://localhost:$portNumber",
          healthDesc = HealthCheckDesc.AlwaysEnabled,
          version = Version.V2
        )
      ),
      frontends = Map("/" -> FrontendDesc(Uri.Path.Root, RemoteDesc.Ref("node")))
    )

  def retry[A](io: IO[A], n: Int): IO[A] =
    io.handleErrorWith { e =>
      if n > 0 then IO.println(s"Retrying $n") *> retry(io, n - 1).delayBy(500.millis)
      else IO.raiseError(e)
    }

  private def setup: cats.effect.Resource[IO, (org.http4s.client.Client[IO], Port, Int)] =
    setupWith(tempFfPreserveRequestIdType = true)

  private def setupWith(tempFfPreserveRequestIdType: Boolean) = {
    val fakeNodePort = portNumber.getAndIncrement()
    val adminPort    = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort  = Port.fromInt(portNumber.getAndIncrement()).get
    for {
      _ <- Fixtures.serve(fakeNode, fakeNodePort)
      _ <- Lobster
        .of(
          LobsterDesc(
            remote = proxy(fakeNodePort),
            port = lobsterPort,
            adminPort = adminPort,
            telemetry = Telemetry.Enabled.No,
            tempFfPreserveRequestIdType = tempFfPreserveRequestIdType
          )
        )
        .background
      cli <- EmberClientBuilder.default[IO].build
      check = cli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
        if r.status.isSuccess then IO.println("Lobster ✅") else IO.raiseError(new Exception("not healthy"))
      )
      _ <- retry(check, 10).toResource
    } yield (cli, lobsterPort, fakeNodePort)
  }

  test("when the remote returns 200") {
    setup.use: (client, lobsterPort, _) =>
      val ok = Fixtures.someJrpcRequest.copy(params = List(200).asJson.some)
      val r  = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(RequestBody.single(ok))
      client.run(r).use { response =>
        response.as[Json].flatMap { json =>
          IO {
            assertEquals(json.hcursor.get[String]("result"), Right("ok"))
            assert(json.hcursor.downField("error").focus.isEmpty)
            assertEquals(json.hcursor.get[Int]("id"), Right(1))
          }
        }
      }
  }

  test("when the remote returns 400 (with a jrpc body)") {
    setup.use: (client, lobsterPort, _) =>
      val ok = Fixtures.someJrpcRequest.copy(params = List(400).asJson.some)
      val r  = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(RequestBody.single(ok))
      client.run(r).use { response =>
        response.as[Json].flatMap { json =>
          IO {
            assertEquals(json.hcursor.downField("error").get[Int]("code"), Right(-32603))
            assertEquals(json.hcursor.downField("error").get[String]("message"), Right("Internal error"))
            assert(json.hcursor.downField("result").focus.isEmpty)
            assertEquals(json.hcursor.get[Int]("id"), Right(1))
          }
        }
      }
  }

  test("when the remote returns 500 (with a jrpc body)") {
    setup.use: (client, lobsterPort, _) =>
      val ok = Fixtures.someJrpcRequest.copy(params = List(500).asJson.some)
      val r  = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(RequestBody.single(ok))
      client.run(r).use { response =>
        response.as[Json].flatMap { json =>
          IO {
            assertEquals(json.hcursor.downField("error").get[Int]("code"), Right(-32603))
            assertEquals(json.hcursor.downField("error").get[String]("message"), Right("Internal error"))
            assert(json.hcursor.downField("result").focus.isEmpty)
            assertEquals(json.hcursor.get[Int]("id"), Right(1))
          }
        }
      }
  }

  test("preserves numeric string id over HTTP") {
    setup.use: (client, lobsterPort, _) =>
      val body = Json.obj(
        "jsonrpc" -> "2.0".asJson,
        "id"      -> "522".asJson,
        "method"  -> "getBalance".asJson,
        "params"  -> List(200).asJson
      )
      val r = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(body)
      client.run(r).use { response =>
        response.as[Json].flatMap { json =>
          IO {
            assertEquals(json.hcursor.get[String]("result"), Right("ok"))
            assertEquals(json.hcursor.downField("id").focus, Some(Json.fromString("522")))
          }
        }
      }
  }

  test("coerces numeric string id to number over HTTP when tempFfPreserveRequestIdType is false") {
    setupWith(tempFfPreserveRequestIdType = false).use: (client, lobsterPort, _) =>
      val body = Json.obj(
        "jsonrpc" -> "2.0".asJson,
        "id"      -> "522".asJson,
        "method"  -> "getBalance".asJson,
        "params"  -> List(200).asJson
      )
      val r = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(body)
      client.run(r).use { response =>
        response.as[Json].flatMap { json =>
          IO {
            assertEquals(json.hcursor.get[String]("result"), Right("ok"))
            assertEquals(json.hcursor.downField("id").focus, Some(Json.fromInt(522)))
          }
        }
      }
  }

  private def fakeNode = {
    // the fake node returns a response with status taken from parameters
    def logic(jrpcRequests: RequestBody) =
      IO.println(s"➡ $jrpcRequests") *>
        (jrpcRequests.shape match
          case Shape.Single =>
            val id             = jrpcRequests.values.head.id
            val status: Status = jrpcRequests.values.head.params
              .flatMap(
                _.asArray
                  .flatMap(_.head.asNumber)
                  .flatMap(_.toInt)
                  .flatMap(i => Status.fromInt(i).toOption)
              )
              .getOrElse(Status.BadRequest)
            val body: Json =
              if status.isSuccess then Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id.asJson, "result" -> resultOk.get)
              else Json.obj("jsonrpc" -> "2.0".asJson, "id" -> id.asJson, "error" -> resultKo.get.asJson)

            IO.delay(println(body.noSpaces)) *>
              Http4sResponse[IO](status = status).withEntity(body).pure
          case _ => IO.pure(Http4sResponse[IO](status = Status.BadRequest)))
    HttpRoutes.of[IO]:
      case r =>
        given ParserMode = ParserMode.Strict
        r.decode[RequestBody](logic)
          .flatTap(r =>
            val body: IO[List[Byte]] = r.body.compile.toList
            // convert list of bytes to string
            body
              .flatTap(body =>
                val b = new String(body.toArray, "UTF-8")
                IO.println(s"⬅ $r, $b")
              )
              .void
          )
  }
}
