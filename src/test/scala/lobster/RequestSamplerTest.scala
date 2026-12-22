// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.NonEmptyList
import cats.effect.IO
import io.circe.parser.parse as parseJson
import lobster.desc.SamplerDesc
import munit.CatsEffectSuite
import org.http4s.Method
import org.http4s.Request
import org.http4s.Status
import org.http4s.Uri
import scala.concurrent.duration.*

class RequestSamplerTest extends CatsEffectSuite:

  private def wireReq(id: Int, method: String, paramsJson: String): WireRequest =
    WireRequest(
      id = RequestID.Num(id),
      method = RpcMethod(method),
      params = Some(parseJson(paramsJson).toTry.get)
    )

  test("noop sampler returns 404 and does nothing on record"):
    val req = Request[IO](Method.GET, Uri.unsafeFromString("/admin/rpc-sample?duration=1s"))
    for
      _    <- RequestSampler.noop.record(RequestBody.single(wireReq(1, "getBlock", "[123]")))
      resp <- RequestSampler.noop.handle(req)
    yield assertEquals(resp.status, Status.NotFound)

  test("two samplers with the same salt produce identical hashes across pods, ignoring id and JSON key order"):
    val podA = RequestSampler.of(SamplerDesc(salt = "shared-secret", maxDuration = 5.seconds))
    val podB = RequestSampler.of(SamplerDesc(salt = "shared-secret", maxDuration = 5.seconds))
    val podC = RequestSampler.of(SamplerDesc(salt = "other-secret", maxDuration = 5.seconds))

    val sampleReq = Request[IO](
      Method.GET,
      Uri.unsafeFromString("/admin/rpc-sample?duration=1s&methods=getTransaction,getBlock")
    )

    def capture(sampler: RequestSampler, body: RequestBody): IO[List[String]] =
      for
        resp <- sampler.handle(sampleReq)
        _ = assertEquals(resp.status, Status.Ok)
        fiber <- resp.bodyText.compile.string.start
        _     <- IO.sleep(100.millis)
        _     <- sampler.record(body)
        text  <- fiber.joinWithNever
      yield text.linesIterator.filter(_.nonEmpty).toList

    val bodyA = RequestBody.multiple(
      NonEmptyList.of(
        wireReq(1, "getTransaction", """["sig1", {"encoding": "json", "maxSupportedTransactionVersion": 0}]"""),
        wireReq(
          2,
          "GETTRANSACTION",
          """["sig1", {"encoding": "json", "maxSupportedTransactionVersion": 0}]"""
        ),                          // wrong case
        wireReq(3, "getSlot", "[]") // filtered out
      )
    )
    val bodyB = RequestBody.single(
      wireReq(999, "getTransaction", """["sig1", {"maxSupportedTransactionVersion": 0, "encoding": "json"}]""")
    )

    for
      linesA <- capture(podA, bodyA)
      linesB <- capture(podB, bodyB)
      linesC <- capture(podC, bodyB)
    yield
      assertEquals(linesA.size, 1)
      assertEquals(linesB.size, 1)
      assertEquals(linesC.size, 1)
      val Array(_, mA, hA) = linesA.head.split(" ")
      val Array(_, mB, hB) = linesB.head.split(" ")
      val Array(_, _, hC)  = linesC.head.split(" ")
      assertEquals(mA, "getTransaction")
      assertEquals(mB, "getTransaction")
      assertEquals(hA.length, 16)
      assertEquals(hA, hB)
      assertNotEquals(hA, hC)

  test("rejects missing or invalid methods parameter with 400 Bad Request"):
    val sampler = RequestSampler.of(SamplerDesc(salt = "s", maxDuration = 5.seconds))
    val missing = Request[IO](Method.GET, Uri.unsafeFromString("/admin/rpc-sample?duration=1s"))
    val invalid = Request[IO](Method.GET, Uri.unsafeFromString("/admin/rpc-sample?duration=1s&methods=bad%20method"))
    for
      r1 <- sampler.handle(missing)
      r2 <- sampler.handle(invalid)
    yield
      assertEquals(r1.status, Status.BadRequest)
      assertEquals(r2.status, Status.BadRequest)

  test("rejects concurrent capture with 409 Conflict and releases cleanly on completion"):
    val sampler   = RequestSampler.of(SamplerDesc(salt = "s", maxDuration = 5.seconds))
    val sampleReq = Request[IO](Method.GET, Uri.unsafeFromString("/admin/rpc-sample?duration=1s&methods=getBlock"))

    for
      first <- sampler.handle(sampleReq)
      _ = assertEquals(first.status, Status.Ok)
      second <- sampler.handle(sampleReq)
      _ = assertEquals(second.status, Status.Conflict)
      _     <- first.body.compile.drain
      third <- sampler.handle(sampleReq)
      _ = assertEquals(third.status, Status.Ok)
      _ <- third.body.compile.drain
    yield ()

  test("releases active slot automatically at deadline even if response body is never consumed"):
    val sampler   = RequestSampler.of(SamplerDesc(salt = "s", maxDuration = 5.seconds))
    val sampleReq = Request[IO](Method.GET, Uri.unsafeFromString("/admin/rpc-sample?duration=1s&methods=getBlock"))

    for
      first <- sampler.handle(sampleReq)
      _ = assertEquals(first.status, Status.Ok)
      _      <- IO.sleep(1150.millis)
      second <- sampler.handle(sampleReq)
      _ = assertEquals(second.status, Status.Ok)
      _ <- second.body.compile.drain
    yield ()

  test("TOML config parses optional [sampler] with env var expansion"):
    val toml =
      """
        |[sampler]
        |salt = "${MY_SHARED_SALT}"
        |maxDuration = "2m"
        |
        |[remote.frontends."/"]
        |httpPath = "/"
        |remote = "node"
        |
        |[remote.backends.node]
        |name = "node"
        |type = "HttpEndpoint"
        |uri = "http://localhost:8545"
        |""".stripMargin

    val parsed = config.parse(toml, Map("MY_SHARED_SALT" -> "super-secret"))
    assert(parsed.isRight, s"Expected Right, got $parsed")
    assertEquals(parsed.toOption.flatMap(_.sampler), Some(SamplerDesc(salt = "super-secret", maxDuration = 2.minutes)))
