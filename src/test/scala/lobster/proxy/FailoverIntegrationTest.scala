// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.effect.Ref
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
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

/**
 * End-to-end HTTP tests for JrpcFailover exercising the full streaming pipeline:
 * HttpRemote -> streams.decode (ErrorHeader/ErrorBody/ErrorBodyEnd) -> Failover -> streams.encode.
 */
class FailoverIntegrationTest extends munit.CatsEffectSuite {

  private val portNumber: AtomicInteger = AtomicInteger(13_300)

  private val largeData: String = "x" * (128 * 1024)

  private def jsonRpcError(id: RequestID, code: Int, message: String, data: Option[String] = None): Json =
    val idJson = id match
      case RequestID.Num(v) => v.asJson
      case RequestID.Txt(v) => v.asJson
    val errFields = List(
      "code"    -> code.asJson,
      "message" -> message.asJson
    ) ++ data.map(d => "data" -> d.asJson)
    Json.obj(
      "jsonrpc" -> "2.0".asJson,
      "id"      -> idJson,
      "error"   -> Json.obj(errFields*)
    )

  private def jsonRpcOk(id: RequestID, result: String): Json =
    val idJson = id match
      case RequestID.Num(v) => v.asJson
      case RequestID.Txt(v) => v.asJson
    Json.obj("jsonrpc" -> "2.0".asJson, "id" -> idJson, "result" -> result.asJson)

  private def setup(
      primaryRoutes: HttpRoutes[IO],
      secondaryRoutes: HttpRoutes[IO],
      nonFailoverErrorCodes: List[Int],
      bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default
  ) = {
    val primaryPort   = portNumber.getAndIncrement()
    val secondaryPort = portNumber.getAndIncrement()
    val adminPort     = Port.fromInt(portNumber.getAndIncrement()).get
    val lobsterPort   = Port.fromInt(portNumber.getAndIncrement()).get

    val desc = LobsterDesc(
      remote = TopologyDesc(
        backends = Map(
          "primary" -> RemoteDesc.HttpEndpoint(
            "primary",
            s"http://localhost:$primaryPort",
            healthDesc = HealthCheckDesc.AlwaysEnabled,
            version = Version.V2
          ),
          "secondary" -> RemoteDesc.HttpEndpoint(
            "secondary",
            s"http://localhost:$secondaryPort",
            healthDesc = HealthCheckDesc.AlwaysEnabled,
            version = Version.V2
          )
        ),
        frontends = Map(
          "/" -> FrontendDesc(
            Some(Uri.Path.Root),
            RemoteDesc.Failover(
              name = "failover",
              primary = RemoteDesc.Ref("primary"),
              fallback = RemoteDesc.Ref("secondary"),
              nonFailoverErrorCodes = nonFailoverErrorCodes
            )
          )
        )
      ),
      port = lobsterPort,
      adminPort = adminPort,
      maxResponseBufferBytes = bufferLimit,
      telemetry = Telemetry.Enabled.No,
      log = scribe.Level.Warn
    )

    for {
      _       <- Fixtures.serve(primaryRoutes, primaryPort)
      _       <- Fixtures.serve(secondaryRoutes, secondaryPort)
      remotes <- MultiInterpreter(Meter.noop[IO], desc.cache, desc.maxResponseBufferBytes).runA(desc.remote)
      _       <- (
        LobsterServer
          .multiEntrypoint(desc.host, desc.port, remotes, desc.parsing, Meter.noop[IO])
          .onFinalize(IO.unit),
        LobsterServer
          .multiAdmin(desc.adminHost, desc.adminPort, remotes)
          .onFinalize(IO.unit)
      ).parTupled
      cli <- EmberClientBuilder.default[IO].build
      check = cli.get(s"http://localhost:$adminPort/admin/probes/health")(r =>
        if r.status.isSuccess then IO.unit else IO.raiseError(new Exception("not healthy"))
      )
      _ <- retry(check, 10).toResource
    } yield (cli, lobsterPort)
  }

  private def retry[A](io: IO[A], n: Int): IO[A] =
    io.handleErrorWith { e =>
      if n > 0 then IO.sleep(300.millis) *> retry(io, n - 1)
      else IO.raiseError(e)
    }

  private def post(client: org.http4s.client.Client[IO], lobsterPort: Port, body: Json): IO[Json] =
    val req = Request[IO](
      uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"),
      method = Method.POST
    ).withEntity(body)
    client.expect[Json](req)

  private def recordingSecondary(calls: Ref[IO, List[List[RequestID]]]): HttpRoutes[IO] =
    HttpRoutes.of[IO] { case r =>
      given ParserMode = ParserMode.Strict
      r.decode[RequestBody] { reqs =>
        val ids       = reqs.toList.map(_.id)
        val responses = reqs.toList.map(wr => jsonRpcOk(wr.id, "from-secondary"))
        val body      = if responses.size == 1 then responses.head else responses.asJson
        calls.update(_ :+ ids) *> Http4sResponse[IO](Status.Ok).withEntity(body).pure
      }
    }

  test("streams large failover error from primary and replays on secondary") {
    val primaryRoutes = HttpRoutes.of[IO] { case r =>
      given ParserMode = ParserMode.Strict
      r.decode[RequestBody] { reqs =>
        val err = jsonRpcError(reqs.values.head.id, -32000, "node overloaded", Some(largeData))
        Http4sResponse[IO](Status.Ok).withEntity(err).pure
      }
    }

    Ref.of[IO, List[List[RequestID]]](Nil).flatMap { secondaryCalls =>
      setup(primaryRoutes, recordingSecondary(secondaryCalls), nonFailoverErrorCodes = List(-32015)).use {
        (cli, port) =>
          val req = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "method" -> "eth_call".asJson)
          for
            res   <- post(cli, port, req)
            calls <- secondaryCalls.get
          yield
            assertEquals(res.hcursor.get[String]("result"), Right("from-secondary"))
            assertEquals(calls, List(List(RequestID.Num(1))))
      }
    }
  }

  test("the root buffer limit forwards an oversized eligible error intact without calling secondary") {
    val error   = jsonRpcError(RequestID.Num(1), -32000, "node overloaded", Some(largeData))
    val primary = HttpRoutes.of[IO] { case _ => Http4sResponse[IO](Status.Ok).withEntity(error).pure }
    val limit   = ResponseBufferLimit.fromBytes(1024).fold(fail(_), identity)
    Ref.of[IO, List[List[RequestID]]](Nil).flatMap { secondaryCalls =>
      setup(primary, recordingSecondary(secondaryCalls), Nil, limit).use { (cli, port) =>
        val req = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "method" -> "eth_call".asJson)
        for
          res   <- post(cli, port, req)
          calls <- secondaryCalls.get
        yield
          assertEquals(res, error)
          assertEquals(calls, Nil)
      }
    }
  }

  test("streams large non-failover error from primary directly to client without calling secondary") {
    val primaryRoutes = HttpRoutes.of[IO] { case r =>
      given ParserMode = ParserMode.Strict
      r.decode[RequestBody] { reqs =>
        val err = jsonRpcError(reqs.values.head.id, -32015, "execution reverted", Some(largeData))
        Http4sResponse[IO](Status.Ok).withEntity(err).pure
      }
    }

    Ref.of[IO, List[List[RequestID]]](Nil).flatMap { secondaryCalls =>
      setup(primaryRoutes, recordingSecondary(secondaryCalls), nonFailoverErrorCodes = List(-32015)).use {
        (cli, port) =>
          val req = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "method" -> "eth_call".asJson)
          for
            res   <- post(cli, port, req)
            calls <- secondaryCalls.get
          yield
            assertEquals(res.hcursor.downField("error").get[Int]("code"), Right(-32015))
            assertEquals(res.hcursor.downField("error").get[String]("message"), Right("execution reverted"))
            assertEquals(res.hcursor.downField("error").get[String]("data"), Right(largeData))
            assertEquals(calls, Nil)
      }
    }
  }

  test("mixed batch: streams successes and non-failover errors, replays contiguous failover errors once") {
    val primaryRoutes = HttpRoutes.of[IO] { case r =>
      given ParserMode = ParserMode.Strict
      r.decode[RequestBody] { reqs =>
        val responses = reqs.toList.map { wr =>
          wr.id match
            case RequestID.Num(1) => jsonRpcOk(wr.id, "from-primary")
            case RequestID.Num(2) => jsonRpcError(wr.id, -32015, "reverted", Some(largeData))
            case RequestID.Num(3) => jsonRpcError(wr.id, -32000, "temporary error", Some(largeData))
            case RequestID.Num(4) => jsonRpcError(wr.id, -32000, "temporary error")
            case other            => jsonRpcOk(other, "from-primary")
        }
        Http4sResponse[IO](Status.Ok).withEntity(responses.asJson).pure
      }
    }

    Ref.of[IO, List[List[RequestID]]](Nil).flatMap { secondaryCalls =>
      setup(primaryRoutes, recordingSecondary(secondaryCalls), nonFailoverErrorCodes = List(-32015)).use {
        (cli, port) =>
          val batch = Json.arr(
            Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "method" -> "eth_call".asJson),
            Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 2.asJson, "method" -> "eth_call".asJson),
            Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 3.asJson, "method" -> "eth_call".asJson),
            Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 4.asJson, "method" -> "eth_call".asJson)
          )
          for
            res   <- post(cli, port, batch)
            calls <- secondaryCalls.get
          yield
            val byId = res.asArray.get.map(j => j.hcursor.get[Int]("id").toOption.get -> j).toMap
            assertEquals(byId.keySet, Set(1, 2, 3, 4))
            assertEquals(byId(1).hcursor.get[String]("result"), Right("from-primary"))
            assertEquals(byId(2).hcursor.downField("error").get[Int]("code"), Right(-32015))
            assertEquals(byId(2).hcursor.downField("error").get[String]("data"), Right(largeData))
            assertEquals(byId(3).hcursor.get[String]("result"), Right("from-secondary"))
            assertEquals(byId(4).hcursor.get[String]("result"), Right("from-secondary"))
            assertEquals(calls, List(List(RequestID.Num(3), RequestID.Num(4))))
      }
    }
  }
}
