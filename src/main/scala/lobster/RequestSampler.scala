// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.syntax.all.*
import fs2.Stream
import io.circe.Printer
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import lobster.desc.SamplerDesc
import org.http4s.MediaType
import org.http4s.Request
import org.http4s.Response
import org.http4s.Status
import org.http4s.dsl.io.*
import org.http4s.headers.`Content-Type`
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.*
import scala.util.Try

/**
 * Opt-in, zero-PII request deduplication sampler exposed on the internal admin server.
 *
 * When no capture session is active, [[record]] is a single volatile read (`null`) with zero
 * allocations. While a session is active, matching incoming JSON-RPC calls are hashed in memory
 * with HMAC-SHA256 using a key derived from the configured shared salt and streamed as
 * `<timestamp_ms> <method> <hmac16>` lines. Only operator-supplied allowlisted method labels
 * (matched case-sensitively per JSON-RPC) are ever emitted; raw client method strings are never
 * written to the output.
 */
trait RequestSampler:
  def record(body: RequestBody): IO[Unit]
  def handle(req: Request[IO]): IO[Response[IO]]

object RequestSampler:

  private val CanonicalPrinter: Printer = Printer.noSpacesSortKeys
  private val QueueCapacity: Int        = 65_536
  private val MaxDrainBatch: Int        = 4_096
  private val PollInterval              = 50.millis
  private val DefaultDuration           = 60.seconds
  private val SaltDomainPrefix          = "lobster-rpc-sample-v1:"
  private val SafeMethodPattern         = "^[A-Za-z0-9_.-]{1,64}$".r

  val noop: RequestSampler = new RequestSampler:
    def record(body: RequestBody): IO[Unit]        = IO.unit
    def handle(req: Request[IO]): IO[Response[IO]] = NotFound("Sampler is not enabled\n")

  private final class ActiveSession(
      // Exact case-sensitive set of trusted operator-supplied JSON-RPC method names.
      val allowedMethods: Set[String],
      val deadlineNanos: Long,
      val queue: ArrayBlockingQueue[String],
      val dropped: AtomicLong
  ):
    def isExpired(nowNanos: Long): Boolean = nowNanos - deadlineNanos >= 0L

  private def deriveKey(rawSalt: String): SecretKeySpec =
    val digest = MessageDigest.getInstance("SHA-256")
    val key    = digest.digest((SaltDomainPrefix + rawSalt).getBytes(StandardCharsets.UTF_8))
    new SecretKeySpec(key, "HmacSHA256")

  private def toHexPrefix16(bytes: Array[Byte]): String =
    val hex = "0123456789abcdef"
    val sb  = new StringBuilder(16)
    var i   = 0
    while i < 8 do
      val b = bytes(i) & 0xff
      sb.append(hex.charAt(b >>> 4))
      sb.append(hex.charAt(b & 0x0f))
      i += 1
    sb.toString

  def of(desc: SamplerDesc): RequestSampler =
    val keySpec  = deriveKey(desc.salt)
    val macLocal = ThreadLocal.withInitial[Mac]: () =>
      val mac = Mac.getInstance("HmacSHA256")
      mac.init(keySpec)
      mac

    val active = new AtomicReference[ActiveSession](null)

    def release(session: ActiveSession): IO[Unit] =
      IO.delay(active.compareAndSet(session, null)).void

    def hashCall(methodLabel: String, params: Option[io.circe.Json]): String =
      val canonical = params.fold("[]")(_.printWith(CanonicalPrinter))
      val mac       = macLocal.get()
      mac.reset()
      mac.update(methodLabel.getBytes(StandardCharsets.UTF_8))
      mac.update(':'.toByte)
      val digest = mac.doFinal(canonical.getBytes(StandardCharsets.UTF_8))
      toHexPrefix16(digest)

    def drainQueue(queue: ArrayBlockingQueue[String], maxItems: Int): String =
      val buf   = new ArrayBuffer[String]()
      var count = 0
      var s     = queue.poll()
      while s != null && count < maxItems do
        buf += s
        count += 1
        s = if count < maxItems then queue.poll() else null
      buf.mkString

    def parseDuration(req: Request[IO]): Either[String, FiniteDuration] =
      req.uri.query.params.get("duration") match
        case None      => Right(DefaultDuration.min(desc.maxDuration))
        case Some(raw) =>
          Try(Duration(raw)).toEither.left
            .map(_ => s"Invalid duration '$raw'")
            .flatMap:
              case fd: FiniteDuration if fd >= 1.second => Right(fd.min(desc.maxDuration))
              case _                                    => Left(s"Duration must be >= 1s, got '$raw'")

    def parseMethods(req: Request[IO]): Either[String, Set[String]] =
      req.uri.query.params.get("methods") match
        case None      => Left("Query parameter 'methods' is required (comma-separated RPC method names)")
        case Some(raw) =>
          val labels = raw.split(",").iterator.map(_.trim).filter(_.nonEmpty).toList
          if labels.isEmpty then Left("Query parameter 'methods' must contain at least one method name")
          else
            labels.find(m => !SafeMethodPattern.matches(m)) match
              case Some(bad) => Left(s"Invalid method name '$bad' (allowed: [A-Za-z0-9_.-]{1,64})")
              case None      => Right(labels.toSet)

    def tryAcquire(allowedMethods: Set[String], duration: FiniteDuration): IO[Option[ActiveSession]] =
      IO.delay {
        val nowNanos = System.nanoTime()
        val existing = active.get()
        if existing != null then
          if !existing.isExpired(nowNanos) then None
          else
            active.compareAndSet(existing, null)
            val session = new ActiveSession(
              allowedMethods = allowedMethods,
              deadlineNanos = nowNanos + duration.toNanos,
              queue = new ArrayBlockingQueue[String](QueueCapacity),
              dropped = new AtomicLong(0L)
            )
            if active.compareAndSet(null, session) then Some(session) else None
        else
          val session = new ActiveSession(
            allowedMethods = allowedMethods,
            deadlineNanos = nowNanos + duration.toNanos,
            queue = new ArrayBlockingQueue[String](QueueCapacity),
            dropped = new AtomicLong(0L)
          )
          if active.compareAndSet(null, session) then Some(session) else None
      }

    new RequestSampler:
      override def record(body: RequestBody): IO[Unit] =
        val session = active.get()
        if session == null then IO.unit
        else
          IO.delay {
            if session.isExpired(System.nanoTime()) then active.compareAndSet(session, null)
            else
              val nowMs = System.currentTimeMillis()
              val iter  = body.values.iterator
              while iter.hasNext do
                val wr = iter.next()
                val m  = wr.method.value
                if session.allowedMethods.contains(m) then
                  val h = hashCall(m, wr.params)
                  if !session.queue.offer(s"$nowMs $m $h\n") then session.dropped.incrementAndGet()
          }

      override def handle(req: Request[IO]): IO[Response[IO]] =
        (parseDuration(req), parseMethods(req)).tupled match
          case Left(err)                  => BadRequest(s"$err\n")
          case Right((duration, methods)) =>
            IO.uncancelable { _ =>
              tryAcquire(methods, duration).flatMap:
                case None          => Conflict("A sampling session is already running on this pod\n")
                case Some(session) =>
                  // Independent timer clears active at deadline even if the client never pulls the body;
                  // cancelled immediately on normal completion, disconnect, or header write failure.
                  (IO.sleep(duration) *> release(session)).start.map { timerFiber =>
                    val cleanup                        = release(session) *> timerFiber.cancel
                    val bodyStream: Stream[IO, String] =
                      val loop = Stream
                        .repeatEval(IO.delay(!session.isExpired(System.nanoTime())))
                        .takeWhile(identity)
                        .evalMap(_ => IO.sleep(PollInterval) *> IO.delay(drainQueue(session.queue, MaxDrainBatch)))
                        .filter(_.nonEmpty)

                      val tail = Stream
                        .eval(IO.delay {
                          val rem     = drainQueue(session.queue, QueueCapacity)
                          val dropped = session.dropped.get()
                          if dropped > 0 then rem + s"# dropped=$dropped\n" else rem
                        })
                        .filter(_.nonEmpty)

                      (loop ++ tail).onFinalize(cleanup)

                    Response[IO](Status.Ok)
                      .withEntity(bodyStream.through(fs2.text.utf8.encode))
                      .withContentType(`Content-Type`(MediaType.text.plain))
                      .withAttribute(DeferredResponse.ReleaseScopeKey, _ => cleanup)
                  }
            }
