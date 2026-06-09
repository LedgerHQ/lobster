// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.testkit.TestControl
import java.time.Instant
import java.time.LocalTime
import java.time.ZonedDateTime
import java.time.ZoneId
import lobster.Fixtures.*
import lobster.desc.RefreshConfig
import org.http4s.MediaType
import org.http4s.Method
import org.http4s.Request
import org.http4s.Status
import org.http4s.headers.`Content-Type`
import org.http4s.implicits.*
import org.typelevel.ci.CIString
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

class BackpressureTest extends munit.CatsEffectSuite {

  // ---- helpers -------------------------------------------------------------

  private val dummyRateLimit =
    RateLimitInfo(limit = 10, remaining = 9, resetAt = Instant.EPOCH, retryAfter = 1.second)

  private def strategyOf(admission: Admission): BackpressureStrategy = new BackpressureStrategy:
    override def acquire(cost: Long): IO[Admission] = IO.pure(admission)

  private def fixedRemote(result: RouteResult): Remote = new Remote:
    override def apply(req: HttpRequest): IO[RouteResult] = IO.pure(result)
    override def healthCheck: Check                       = Check.always

  private val explodingRemote: Remote = new Remote:
    override def apply(req: HttpRequest): IO[RouteResult] =
      IO(fail("guarded remote must not be called when the strategy rejects"))
    override def healthCheck: Check = Check.always

  private def batchOf(n: Int): HttpRequest =
    val reqs = NonEmptyList.fromListUnsafe((1 to n).toList.map(i => mkJrpcRequest("m", id = i)))
    HttpRequest("uri", RequestBody.multiple(reqs), Map.empty)

  private def isFound(r: RouteResult): Boolean = r match
    case RouteResult.Found(_, _) => true
    case _                       => false
  private def isExhausted(r: RouteResult): Boolean = r match
    case RouteResult.Exhausted(_) => true
    case _                        => false
  private def isAdmitted(a: Admission): Boolean = a match
    case Admission.Admitted(_) => true
    case _                     => false
  private def isRejected(a: Admission): Boolean = a match
    case Admission.Rejected(_) => true
    case _                     => false

  private def bucket(capacity: Long, refresh: RefreshConfig) =
    TokenBucket.resource(capacity, refresh, Meter.noop[IO])

  private val noRefill = RefreshConfig(interval = 1.hour, time = None)

  // ---- Backpressure node ---------------------------------------------------

  test("admits and forwards to the guarded remote when the strategy admits") {
    val node = Backpressure(RemoteMock(42, healthy = true), strategyOf(Admission.Admitted(dummyRateLimit)))
    RemoteClient(node)
      .process(someRequest)
      .map(res => assertEquals(res, Some(CompletedResponse.simpleMock(42))))
  }

  test("returns Exhausted (passing through the rate-limit info) when the strategy rejects") {
    val info = RateLimitInfo(limit = 10, remaining = 0, resetAt = Instant.ofEpochSecond(1000), retryAfter = 7.seconds)
    val node = Backpressure(explodingRemote, strategyOf(Admission.Rejected(info)))
    node(someRequest).map {
      case RouteResult.Exhausted(rl) => assertEquals(rl, info)
      case other                     => fail(s"expected Exhausted, got $other")
    }
  }

  test("debits one token per JSON-RPC call, all-or-nothing across a batch") {
    bucket(5, noRefill).use { strategy =>
      val node = Backpressure(RemoteMock(1, healthy = true), strategy)
      for
        r3a <- node(batchOf(3)) // 5 -> 2, admitted
        r3b <- node(batchOf(3)) // needs 3, only 2 left -> whole batch rejected
        r2  <- node(batchOf(2)) // 2 -> 0, admitted
        r1  <- node(batchOf(1)) // needs 1, none left -> rejected
      yield
        assert(isFound(r3a), r3a)
        assert(isExhausted(r3b), r3b)
        assert(isFound(r2), r2)
        assert(isExhausted(r1), r1)
    }
  }

  // ---- TokenBucket.acquire -------------------------------------------------

  test("TokenBucket.acquire debits atomically and rejects when short") {
    bucket(3, noRefill).use { tb =>
      for
        a <- tb.acquire(2) // 3 -> 1
        b <- tb.acquire(2) // needs 2, only 1 -> rejected
        c <- tb.acquire(1) // 1 -> 0
        d <- tb.acquire(1) // rejected
      yield
        assert(isAdmitted(a), a)
        assert(isRejected(b), b)
        assert(isAdmitted(c), c)
        assert(isRejected(d), d)
    }
  }

  // ---- nextRefillDelay (pure, modulo phase-aligned grid) -------------------

  private def utc(h: Int, m: Int, s: Int = 0): ZonedDateTime =
    ZonedDateTime.of(2026, 6, 5, h, m, s, 0, ZoneId.of("UTC"))

  test("nextRefillDelay: daily grid at midnight") {
    assertEquals(TokenBucket.nextRefillDelay(utc(14, 0), LocalTime.of(0, 0), 24.hours).toNanos, 10.hours.toNanos)
  }

  test("nextRefillDelay: hourly grid anchored at :30") {
    assertEquals(TokenBucket.nextRefillDelay(utc(10, 0), LocalTime.of(0, 30), 1.hour).toNanos, 30.minutes.toNanos)
  }

  test("nextRefillDelay: only time-mod-interval matters (00:00 and 00:05 are the same 5m grid)") {
    val at0 = TokenBucket.nextRefillDelay(utc(14, 2, 30), LocalTime.of(0, 0), 5.minutes)
    val at5 = TokenBucket.nextRefillDelay(utc(14, 2, 30), LocalTime.of(0, 5), 5.minutes)
    assertEquals(at0.toNanos, at5.toNanos)
    assertEquals(at0.toNanos, (2.minutes + 30.seconds).toNanos) // next 5m mark is 14:05:00
  }

  test("nextRefillDelay: phase-shifted 5m grid anchored at :02") {
    assertEquals(TokenBucket.nextRefillDelay(utc(0, 0, 0), LocalTime.of(0, 2), 5.minutes).toNanos, 2.minutes.toNanos)
  }

  test("nextRefillDelay: already on a grid point waits a full interval (no startup double-fire)") {
    assertEquals(TokenBucket.nextRefillDelay(utc(5, 0, 0), LocalTime.of(0, 0), 1.hour).toNanos, 1.hour.toNanos)
  }

  test("nextRefillDelay: DST spring-forward keeps the grid real-time spaced") {
    // 2026-03-29 Europe/Paris springs forward at 02:00 (the day is 23h long). From local 00:00
    // to the 12:00 anchor is only 11h of real time.
    val now = ZonedDateTime.of(2026, 3, 29, 0, 0, 0, 0, ZoneId.of("Europe/Paris"))
    assertEquals(TokenBucket.nextRefillDelay(now, LocalTime.of(12, 0), 24.hours).toNanos, 11.hours.toNanos)
  }

  // ---- refill fiber (deterministic virtual time) ---------------------------

  test("refill fiber resets the bucket every interval (time absent: phased to startup)") {
    val prog = bucket(3, RefreshConfig(interval = 10.seconds, time = None)).use { tb =>
      for
        _  <- tb.acquire(3)        // empty the bucket
        r1 <- tb.acquire(1)        // t=0: rejected
        _  <- IO.sleep(11.seconds) // past the t=10s refill
        r2 <- tb.acquire(1)        // refilled -> admitted
      yield (r1, r2)
    }
    TestControl.executeEmbed(prog).map { (r1, r2) =>
      assert(isRejected(r1), r1)
      assert(isAdmitted(r2), r2)
    }
  }

  test("refill fiber phase-aligns the first refill to the anchor (TestControl clock starts at epoch)") {
    // Anchor 00:00:03 UTC with a 10s grid => first refill at t=3s, not t=10s.
    val refresh = RefreshConfig(interval = 10.seconds, time = Some(LocalTime.of(0, 0, 3)), zone = ZoneId.of("UTC"))
    val prog    = bucket(2, refresh).use { tb =>
      for
        _  <- tb.acquire(2)       // empty the bucket
        _  <- IO.sleep(2.seconds) // t=2s, before the first refill (3s)
        r1 <- tb.acquire(1)       // still rejected
        _  <- IO.sleep(2.seconds) // t=4s, after the first refill (3s)
        r2 <- tb.acquire(1)       // refilled -> admitted
      yield (r1, r2)
    }
    TestControl.executeEmbed(prog).map { (r1, r2) =>
      assert(isRejected(r1), r1)
      assert(isAdmitted(r2), r2)
    }
  }

  test("retry hint shrinks as the next refill approaches") {
    val prog = bucket(1, RefreshConfig(interval = 10.seconds, time = None)).use { tb =>
      for
        _  <- IO.sleep(1.second) // let the fiber publish its deadline (next refill at t=10s)
        _  <- tb.acquire(1)      // empty the bucket
        a1 <- tb.acquire(1)      // t=1s: retry in 9s
        _  <- IO.sleep(4.seconds)
        a5 <- tb.acquire(1)      // t=5s: retry in 5s
      yield (a1, a5)
    }
    TestControl.executeEmbed(prog).map {
      case (Admission.Rejected(i1), Admission.Rejected(i5)) =>
        assertEquals(i1.retryAfter, 9.seconds)
        assertEquals(i5.retryAfter, 5.seconds)
        assertEquals(i1.limit, 1L)     // capacity
        assertEquals(i1.remaining, 0L) // bucket was emptied
      case other => fail(s"expected two rejections carrying rate-limit info, got $other")
    }
  }

  // ---- frontend rendering of Exhausted -------------------------------------

  private val jrpcPost =
    Request[IO](Method.POST, uri"/")
      .withEntity("""{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}""")
      .withContentType(`Content-Type`(MediaType.application.json))

  test("frontend renders Exhausted as 429 with Retry-After + X-RateLimit headers and a JSON-RPC error body") {
    val info = RateLimitInfo(limit = 100, remaining = 3, resetAt = Instant.ofEpochSecond(1000), retryAfter = 5.seconds)
    val routes = LobsterServer.branch(Frontend(fixedRemote(RouteResult.Exhausted(info)), None), ParserMode.Strict)
    routes.run(jrpcPost).value.flatMap {
      case Some(resp) =>
        resp.as[String].map { body =>
          def header(name: String): Option[String] =
            resp.headers.headers.find(_.name == CIString(name)).map(_.value)
          assertEquals(resp.status, Status.TooManyRequests)
          assertEquals(header("Retry-After"), Some("5"))
          assertEquals(header("X-RateLimit-Limit"), Some("100"))
          assertEquals(header("X-RateLimit-Remaining"), Some("3"))
          assertEquals(header("X-RateLimit-Reset"), Some("1000"))
          assert(body.contains("-32005"), body)
          assert(body.contains("rate limit exhausted"), body)
        }
      case None => IO(fail("expected a response"))
    }
  }

  test("frontend attaches X-RateLimit headers on 200 but omits Retry-After") {
    val info =
      RateLimitInfo(limit = 100, remaining = 90, resetAt = Instant.ofEpochSecond(2000), retryAfter = 10.seconds)
    val found  = RouteResult.Found(HttpResponse(Status.Ok, fs2.Stream.empty), Some(info))
    val routes = LobsterServer.branch(Frontend(fixedRemote(found), None), ParserMode.Strict)
    routes.run(jrpcPost).value.flatMap {
      case Some(resp) =>
        IO {
          def header(name: String): Option[String] =
            resp.headers.headers.find(_.name == CIString(name)).map(_.value)
          assertEquals(resp.status, Status.Ok)
          assertEquals(header("X-RateLimit-Limit"), Some("100"))
          assertEquals(header("X-RateLimit-Remaining"), Some("90"))
          assertEquals(header("X-RateLimit-Reset"), Some("2000"))
          assert(header("Retry-After").isEmpty, s"Retry-After must not be sent on 200, got ${resp.headers}")
        }
      case None => IO(fail("expected a response"))
    }
  }
}
