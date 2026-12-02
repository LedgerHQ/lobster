// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import io.circe.Json
import java.nio.charset.StandardCharsets.UTF_8
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Counter
import org.typelevel.otel4s.metrics.Meter

final case class CoalesceInstruments(joined: Counter[IO, Long]):
  def recordJoined(method: RpcMethod, remoteName: Attribute[String]): IO[Unit] =
    joined.inc(remoteName, Attribute("method", method.value))

object CoalesceInstruments:
  def init(meter: Meter[IO]): IO[CoalesceInstruments] =
    meter
      .counter[Long]("lobster_remote_coalesce_joined_number")
      .withDescription("Number of JSON-RPC requests deduplicated by joining an identical in-flight upstream call")
      .withUnit("{request}")
      .create
      .map(CoalesceInstruments(_))

  val noop: CoalesceInstruments = CoalesceInstruments(Counter.noop[IO, Long])

/**
 * Deduplicates identical in-flight single HTTP JSON-RPC requests (singleflight).
 *
 * When multiple callers send the same `(method, params)` concurrently while an upstream call is
 * already running, only the first caller (leader) executes `inner`. Followers wait on the
 * leader's `Deferred` and receive the leader's successful response bytes with their own `id`
 * spliced in (zero JSON re-parsing).
 *
 * Safety invariants:
 *   - No caching: the in-flight entry is removed as soon as the leader completes (or exits early),
 *     so subsequent requests always execute fresh upstream calls.
 *   - Bounded memory: if the leader's response exceeds `maxResponseBytes`, the leader drops the
 *     flight (`Outcome.Fallback`) and continues streaming normally while followers call `inner`
 *     directly.
 *   - Failure / cancellation isolation: if the leader fails, receives an RPC error, or is canceled,
 *     the flight is removed and completed with `Outcome.Fallback` so followers never hang and
 *     execute `inner` independently.
 *   - Batches (`Shape.Multiple`) and WebSocket requests (`Transport.Ws`) pass through untouched.
 */
class Coalesce(
    inner: Remote,
    inFlight: Ref[IO, Map[Coalesce.Key, Coalesce.Flight]],
    name: String,
    maxResponseBytes: Int = Coalesce.DefaultMaxResponseBytes,
    instruments: CoalesceInstruments = CoalesceInstruments.noop
) extends Remote:

  import Coalesce.*

  private val nameAttribute = Attribute("remote.name", name)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): Key =
    Key(wr.method.value, wr.params.map(_.noSpaces), metadata)

  private def needsJsonEscape(s: String): Boolean =
    @scala.annotation.tailrec
    def loop(i: Int): Boolean =
      if i >= s.length then false
      else
        val c = s.charAt(i)
        if c == '"' || c == '\\' || c < 0x20 then true
        else loop(i + 1)
    loop(0)

  private def idToken(id: RequestID): Array[Byte] = id match
    case RequestID.Num(v) => s""""id":$v""".getBytes(UTF_8)
    case RequestID.Txt(v) =>
      if !needsJsonEscape(v) then s""""id":"$v"""".getBytes(UTF_8)
      else s""""id":${Json.fromString(v).noSpaces}""".getBytes(UTF_8)

  private def synthesize(
      req: WireRequest,
      bytes: Array[Byte],
      bounds: (Int, Int),
      metadata: Option[Chunk[Byte]]
  ): Chunk[ResponseFrame] =
    val (start, end) = bounds
    val newId        = idToken(req.id)
    val c            = Chunk.array(bytes)
    val patched      = c.take(start) ++ Chunk.array(newId) ++ c.drop(end)
    val ctx          = IDContext(req.id, start, start + newId.length)
    Chunk(ResponseFrame.Header(Chunk.empty), ResponseFrame.BodyEnd(patched, Some(ctx), metadata))

  private def removeFlight(key: Key, flight: Flight): IO[Unit] =
    inFlight.update(m => if m.get(key).exists(_ eq flight) then m - key else m)

  private def finishFlight(key: Key, flight: Flight, outcome: Outcome): IO[Unit] =
    removeFlight(key, flight) *> flight.done.complete(outcome).void

  private def interceptLeader(key: Key, flight: Flight): Pipe[IO, ResponseFrame, ResponseFrame] =
    def go(s: Stream[IO, ResponseFrame], acc: Chunk[Byte], overflowed: Boolean): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          go(rest, acc, overflowed)
        case Some((chunk, rest)) =>
          def step(
              idx: Int,
              curAcc: Chunk[Byte],
              curOverflow: Boolean
          ): Pull[IO, ResponseFrame, (Chunk[Byte], Boolean)] =
            if idx >= chunk.size then Pull.pure((curAcc, curOverflow))
            else
              chunk(idx) match
                case h: ResponseFrame.Header =>
                  if curOverflow then step(idx + 1, Chunk.empty, true)
                  else if curAcc.size + h.chunk.size > maxResponseBytes then
                    Pull.eval(finishFlight(key, flight, Outcome.Fallback)) >> step(idx + 1, Chunk.empty, true)
                  else step(idx + 1, curAcc ++ h.chunk, false)

                case b: ResponseFrame.Body =>
                  if curOverflow then step(idx + 1, Chunk.empty, true)
                  else if curAcc.size + b.chunk.size > maxResponseBytes then
                    Pull.eval(finishFlight(key, flight, Outcome.Fallback)) >> step(idx + 1, Chunk.empty, true)
                  else step(idx + 1, curAcc ++ b.chunk, false)

                case e: ResponseFrame.BodyEnd =>
                  if curOverflow then step(idx + 1, Chunk.empty, true)
                  else if curAcc.size + e.chunk.size > maxResponseBytes then
                    Pull.eval(finishFlight(key, flight, Outcome.Fallback)) >> step(idx + 1, Chunk.empty, true)
                  else
                    val allBytes = curAcc ++ e.chunk
                    val outcome  = e.id match
                      case Some(ctx) => Outcome.Shared(allBytes.toArray, (ctx.from, ctx.to), e.metadata)
                      case None      => Outcome.Fallback
                    Pull.eval(finishFlight(key, flight, outcome)) >> step(idx + 1, Chunk.empty, true)

                case _ =>
                  if curOverflow then step(idx + 1, Chunk.empty, true)
                  else Pull.eval(finishFlight(key, flight, Outcome.Fallback)) >> step(idx + 1, Chunk.empty, true)

          step(0, acc, overflowed).flatMap: (nextAcc, nextOverflow) =>
            Pull.output(chunk) >> go(rest, nextAcc, nextOverflow)

        case None =>
          Pull.done

    s => go(s, Chunk.empty, overflowed = false).stream

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    if req.transport != Transport.Http || req.body.shape != Shape.Single then inner(req)
    else
      val wr                                  = req.body.values.head
      val key                                 = keyFor(wr, req.metadata)
      val acquire: IO[Either[Flight, Flight]] =
        Deferred[IO, Outcome].flatMap: freshDeferred =>
          val fresh = new Flight(freshDeferred)
          inFlight.modify: map =>
            map.get(key) match
              case Some(existing) => (map, Right(existing))
              case None           => (map.updated(key, fresh), Left(fresh))

      val release: Either[Flight, Flight] => IO[Unit] =
        case Left(leaderFlight) => finishFlight(key, leaderFlight, Outcome.Fallback)
        case Right(_)           => IO.unit

      Stream
        .bracket(acquire)(release)
        .flatMap:
          case Left(leaderFlight) =>
            inner(req).through(interceptLeader(key, leaderFlight))

          case Right(existingFlight) =>
            Stream
              .eval(existingFlight.done.get)
              .flatMap:
                case Outcome.Shared(bytes, bounds, metadata) =>
                  Stream.exec(instruments.recordJoined(wr.method, nameAttribute)) ++
                    Stream.chunk(synthesize(wr, bytes, bounds, metadata))
                case Outcome.Fallback =>
                  inner(req)

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("coalesces" -> inner)

object Coalesce:

  val DefaultMaxResponseBytes: Int = 1024 * 1024

  final case class Key(method: String, paramsJson: Option[String], metadata: Map[String, String])

  enum Outcome:
    case Shared(bytes: Array[Byte], bounds: (Int, Int), metadata: Option[Chunk[Byte]])
    case Fallback

  final class Flight(val done: Deferred[IO, Outcome])

  def make(
      inner: Remote,
      name: String,
      maxResponseBytes: Int = DefaultMaxResponseBytes,
      instruments: CoalesceInstruments = CoalesceInstruments.noop
  ): IO[Coalesce] =
    Ref
      .of[IO, Map[Key, Flight]](Map.empty)
      .map: inFlight =>
        new Coalesce(inner, inFlight, name, maxResponseBytes, instruments)
