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
 * When no capture session is active, [[record]] is a single volatile read (`None`) with zero
 * allocations. While a session is active, matching incoming JSON-RPC calls are hashed in memory
 * with HMAC-SHA256 using a key derived from the configured shared salt and streamed as
 * `<timestamp_ms> <method> <hmac16>` lines.
 */
trait RequestSampler:
  def record(body: RequestBody): IO[Unit]
  def handle(req: Request[IO]): IO[Response[IO]]

object RequestSampler:

  private val CanonicalPrinter: Printer = Printer.noSpacesSortKeys
  private val QueueCapacity: Int        = 65_536
  private val PollInterval              = 50.millis
  private val DefaultDuration           = 60.seconds
  private val SaltDomainPrefix          = "lobster-rpc-sample-v1:"

  val noop: RequestSampler = new RequestSampler:
    def record(body: RequestBody): IO[Unit]        = IO.unit
    def handle(req: Request[IO]): IO[Response[IO]] = NotFound("Sampler is not enabled\n")

  private final class ActiveSession(
      val methodsLower: Set[String], // empty means all methods
      val queue: ArrayBlockingQueue[String],
      val dropped: AtomicLong
  )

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

    def hashCall(method: String, params: Option[io.circe.Json]): String =
      val canonical = params.fold("[]")(_.printWith(CanonicalPrinter))
      val mac       = macLocal.get()
      mac.reset()
      mac.update(method.getBytes(StandardCharsets.UTF_8))
      mac.update(':'.toByte)
      val digest = mac.doFinal(canonical.getBytes(StandardCharsets.UTF_8))
      toHexPrefix16(digest)

    def drainQueue(queue: ArrayBlockingQueue[String]): String =
      val buf = new ArrayBuffer[String]()
      var s   = queue.poll()
      while s != null do
        buf += s
        s = queue.poll()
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

    def parseMethods(req: Request[IO]): Set[String] =
      req.uri.query.params
        .get("methods")
        .map(_.split(",").iterator.map(_.trim.toLowerCase).filter(_.nonEmpty).toSet)
        .getOrElse(Set.empty)

    new RequestSampler:
      override def record(body: RequestBody): IO[Unit] =
        val session = active.get()
        if session == null then IO.unit
        else
          IO.delay {
            val nowMs = System.currentTimeMillis()
            val iter  = body.values.iterator
            while iter.hasNext do
              val wr = iter.next()
              val m  = wr.method.value
              if session.methodsLower.isEmpty || session.methodsLower.contains(m.toLowerCase) then
                val h = hashCall(m, wr.params)
                if !session.queue.offer(s"$nowMs $m $h\n") then session.dropped.incrementAndGet()
          }

      override def handle(req: Request[IO]): IO[Response[IO]] =
        parseDuration(req) match
          case Left(err)       => BadRequest(s"$err\n")
          case Right(duration) =>
            val session = new ActiveSession(
              methodsLower = parseMethods(req),
              queue = new ArrayBlockingQueue[String](QueueCapacity),
              dropped = new AtomicLong(0L)
            )
            IO.delay(active.compareAndSet(null, session))
              .flatMap:
                case false => Conflict("A sampling session is already running on this pod\n")
                case true  =>
                  val bodyStream: Stream[IO, String] =
                    Stream
                      .eval(IO.monotonic.map(_ + duration))
                      .flatMap { deadline =>
                        val loop = Stream
                          .repeatEval(IO.monotonic.map(_ < deadline))
                          .takeWhile(identity)
                          .evalMap(_ => IO.sleep(PollInterval) *> IO.delay(drainQueue(session.queue)))
                          .filter(_.nonEmpty)

                        val tail = Stream
                          .eval(IO.delay {
                            val rem     = drainQueue(session.queue)
                            val dropped = session.dropped.get()
                            if dropped > 0 then rem + s"# dropped=$dropped\n" else rem
                          })
                          .filter(_.nonEmpty)

                        loop ++ tail
                      }
                      .onFinalize(IO.delay(active.compareAndSet(session, null)).void)

                  Response[IO](Status.Ok)
                    .withEntity(bodyStream.through(fs2.text.utf8.encode))
                    .withContentType(`Content-Type`(MediaType.text.plain))
                    .pure[IO]
