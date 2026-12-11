// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.FiberIO
import cats.effect.IO
import cats.effect.Resource
import cats.effect.std.Semaphore
import cats.effect.std.Supervisor
import cats.syntax.all.*
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.Stream
import fs2.concurrent.Channel
import java.util.concurrent.ConcurrentHashMap
import lobster.cache.ResponseCache
import lobster.cache.StreamingFill
import org.typelevel.otel4s.Attribute
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Wraps an inner [[Remote]], serving recent successful responses from a process-wide cache and
 * coalescing concurrent identical HTTP misses via Varnish-style *stream-while-fetch*
 * ([[StreamingFill]]):
 *   - Cache hits are served directly from Caffeine with caller `id` spliced (zero JSON re-parsing).
 *   - On concurrent misses, one leader fetches upstream while appending frames to a shared
 *     [[StreamingFill]]; followers arriving at any point from `t = 0` until `BodyEnd` stream from
 *     the shared buffer at their own cursor — zero `TTFB -> BodyEnd` dead window, zero N+1
 *     buffering or duplicate `cache.put`, and zero slow-follower channel overflow.
 *   - Once TTFB arrives or a follower attaches, the leader's upstream fiber runs detached on a
 *     [[Supervisor]] so a leader disconnect does not truncate followers or abort cache population.
 *   - Setting `ttl <= 0` skips Caffeine storage and acts as pure in-flight request deduplication.
 */
class Cached(
    inner: Remote,
    cache: ResponseCache,
    ttl: FiniteDuration,
    name: String,
    instruments: Instruments = Instruments.noop,
    supervisor: Option[Supervisor[IO]] = None
) extends Remote:

  import Cached.*

  private val nodeId: Int          = System.identityHashCode(this)
  private val nameAttribute        = Attribute("remote.name", name)
  private val inFlight             = new ConcurrentHashMap[ResponseCache.Key, StreamingFill]()
  private val shouldStore: Boolean = ttl > Duration.Zero

  private val spawn: IO[Unit] => IO[FiberIO[Unit]] =
    supervisor.fold((io: IO[Unit]) => io.start)(_.supervise)

  private def keyFor(wr: WireRequest, metadata: Map[String, String]): ResponseCache.Key =
    ResponseCache.Key(nodeId, wr.method.value, wr.params, metadata)

  private def storeIfEnabled(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      wr: WireRequest,
      ctx: IDContext,
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    if shouldStore then cache.put(key, bytes, wr.id, (ctx.from, ctx.to), ttl, metadata)
    else IO.unit

  private def writeThrough(req: RPCRequest): Stream[IO, ResponseFrame] =
    // Exclude ambiguous duplicate JSON-RPC IDs from caching so one item's response cannot
    // be stored under another item's cache key.
    val missByID = req.body.values.toList.groupBy(_.id).collect { case (id, List(wr)) => id -> wr }
    inner(req).through(intercept(missByID, req.metadata))

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(
        req.body.values.toList.traverse { wr =>
          if shouldStore then cache.get(keyFor(wr, req.metadata)).tupleLeft(wr)
          else IO.pure((wr, None))
        }
      )
      .flatMap { lookups =>
        val (hits, misses) = lookups.partitionMap {
          case (wr, Some(entry)) => Left(wr -> entry)
          case (wr, None)        => Right(wr)
        }

        val recordOutcome = Stream.exec(
          instruments.recordCacheOutcome(hits.map((wr, _) => wr), hit = true, nameAttribute) *>
            instruments.recordCacheOutcome(misses, hit = false, nameAttribute)
        )

        val hitStream =
          Stream.emits(
            hits.flatMap((wr, entry) => ResponseFrame.withId(entry.bytes, entry.bounds, wr.id, entry.metadata).toList)
          )

        val responses = NonEmptyList.fromList(misses) match
          case None           => hitStream
          case Some(missList) =>
            if req.transport == Transport.Http then hitStream ++ handleHttpMisses(req, missList)
            else
              val missBody =
                if missList.tail.isEmpty then RequestBody.single(missList.head)
                else RequestBody.multiple(missList)
              hitStream ++ writeThrough(req.withBody(missBody))

        recordOutcome ++ responses
      }

  private def handleHttpMisses(req: RPCRequest, missList: NonEmptyList[WireRequest]): Stream[IO, ResponseFrame] =
    if missList.tail.isEmpty then
      val wr  = missList.head
      val key = keyFor(wr, req.metadata)
      handleSingleMiss(req.withBody(RequestBody.single(wr)), wr, key)
    else handleBatchMisses(req, missList)

  /**
   * Atomically claims leadership for an in-flight fill or attaches as a follower to an existing one.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_hash.c#L429 Varnish HSH_Lookup (busy objcore)]]
   */
  private def claimFlight(key: ResponseCache.Key): IO[Claim] =
    StreamingFill.create.flatMap { fresh =>
      IO.delay(inFlight.putIfAbsent(key, fresh)).flatMap {
        case null     => IO.pure(Claim.Leader(fresh))
        case existing =>
          existing.addFollower.map:
            case true  => Claim.Joined(existing)
            case false => Claim.JustCompleted
      }
    }

  private def handleSingleMiss(
      singleReq: RPCRequest,
      wr: WireRequest,
      key: ResponseCache.Key
  ): Stream[IO, ResponseFrame] =
    Stream
      .eval(claimFlight(key))
      .flatMap:
        case Claim.Leader(fill) =>
          runLeader(singleReq, wr, key, fill)
        case Claim.Joined(existing) =>
          existing.follow(
            id = wr.id,
            onFirstFrame = instruments.recordCoalesceJoined(wr.method, nameAttribute),
            fallback = writeThrough(singleReq)
          )
        case Claim.JustCompleted =>
          // The existing fill just completed; re-check cache before falling back to upstream.
          Stream
            .eval(if shouldStore then cache.get(key) else IO.pure(None))
            .flatMap:
              case Some(entry) =>
                Stream.exec(instruments.recordCoalesceJoined(wr.method, nameAttribute)) ++
                  Stream.chunk(ResponseFrame.withId(entry.bytes, entry.bounds, wr.id, entry.metadata))
              case None =>
                writeThrough(singleReq)

  private def handleBatchMisses(req: RPCRequest, missList: NonEmptyList[WireRequest]): Stream[IO, ResponseFrame] =
    Stream
      .eval(
        missList.toList.traverse { wr =>
          val key = keyFor(wr, req.metadata)
          IO.delay(inFlight.get(key)).flatMap {
            case existing if existing != null =>
              existing.addFollower.map:
                case true  => Left((wr, existing))
                case false => Right(wr)
            case _ => IO.pure(Right(wr))
          }
        }
      )
      .flatMap { partitioned =>
        val (joined, remaining) = partitioned.partitionMap(identity)
        if joined.isEmpty then writeThrough(req.withBody(RequestBody.multiple(missList)))
        else
          Stream.eval(Semaphore[IO](1)).flatMap { sem =>
            val remainingPart = NonEmptyList.fromList(remaining).toList.map { rem =>
              val body =
                if rem.tail.isEmpty then RequestBody.single(rem.head)
                else RequestBody.multiple(rem)
              writeThrough(req.withBody(body)).through(rpcObjectSyncPipe(sem))
            }
            val joinedPart = joined.map { (wr, fill) =>
              val itemReq = req.withBody(RequestBody.single(wr))
              fill
                .follow(
                  id = wr.id,
                  onFirstFrame = instruments.recordCoalesceJoined(wr.method, nameAttribute),
                  fallback = writeThrough(itemReq)
                )
                .through(rpcObjectSyncPipe(sem))
            }
            Stream.emits(remainingPart ++ joinedPart).parJoinUnbounded
          }
      }

  /**
   * Runs the upstream fetch on a detached supervised fiber so a leader client disconnect after TTFB
   * (or once followers have attached) does not abort live followers or cache population.
   *
   * @see [[https://github.com/varnishcache/varnish-cache/blob/varnish-8.0.0/bin/varnishd/cache/cache_fetch.c#L612 Varnish vbf_stp_fetchbody]]
   */
  private def runLeader(
      req: RPCRequest,
      wr: WireRequest,
      key: ResponseCache.Key,
      fill: StreamingFill
  ): Stream[IO, ResponseFrame] =
    val maxBytes    = cache.maxBytes
    val removeEntry = IO.delay(inFlight.remove(key, fill)).void

    def sendLeader(leaderChan: Channel[IO, LeaderMsg], frame: ResponseFrame, alive: Boolean): IO[Boolean] =
      if !alive then IO.pure(false)
      else leaderChan.send(LeaderMsg.Data(Chunk.singleton(frame))).map(_.isRight)

    def pumpRaw(s: Stream[IO, ResponseFrame], leaderChan: Channel[IO, LeaderMsg]): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty => pumpRaw(rest, leaderChan)
        case Some((chunk, rest))                  =>
          Pull
            .eval(leaderChan.send(LeaderMsg.Data(chunk)))
            .flatMap:
              case Right(()) => pumpRaw(rest, leaderChan)
              case Left(_)   => Pull.done
        case None => Pull.done

    def pumpFilling(
        s: Stream[IO, ResponseFrame],
        leaderChan: Channel[IO, LeaderMsg],
        leaderAlive: Boolean
    ): Pull[IO, Nothing, Unit] =
      s.pull.uncons.flatMap:
        case Some((chunk, rest)) if chunk.isEmpty =>
          pumpFilling(rest, leaderChan, leaderAlive)
        case Some((chunk, rest)) =>
          def step(idx: Int, mode: PumpMode): Pull[IO, Nothing, PumpMode] =
            if idx >= chunk.size then Pull.pure(mode)
            else
              val frame = chunk(idx)
              mode match
                case PumpMode.Passthrough(false) =>
                  Pull.pure(mode)
                case PumpMode.Passthrough(true) =>
                  Pull
                    .eval(sendLeader(leaderChan, frame, alive = true))
                    .flatMap(a => step(idx + 1, PumpMode.Passthrough(a)))
                case PumpMode.Filling(alive) =>
                  frame match
                    case h: ResponseFrame.Header =>
                      Pull.eval(fill.append(h, maxBytes)(removeEntry)).flatMap { appended =>
                        Pull.eval(sendLeader(leaderChan, h, alive)).flatMap { nextAlive =>
                          val nextMode =
                            if appended then PumpMode.Filling(nextAlive) else PumpMode.Passthrough(nextAlive)
                          step(idx + 1, nextMode)
                        }
                      }

                    case b: ResponseFrame.Body =>
                      Pull.eval(fill.append(b, maxBytes)(removeEntry)).flatMap { appended =>
                        Pull.eval(sendLeader(leaderChan, b, alive)).flatMap { nextAlive =>
                          val nextMode =
                            if appended then PumpMode.Filling(nextAlive) else PumpMode.Passthrough(nextAlive)
                          step(idx + 1, nextMode)
                        }
                      }

                    case e: ResponseFrame.BodyEnd =>
                      val finishOp = fill.complete(e, maxBytes)(
                        onComplete = allBytes =>
                          e.id match
                            case Some(ctx) if ctx.value == wr.id => storeIfEnabled(key, allBytes, wr, ctx, e.metadata)
                            case _                               => IO.unit,
                        onRemove = removeEntry
                      )
                      Pull.eval(finishOp *> sendLeader(leaderChan, e, alive)).flatMap { nextAlive =>
                        step(idx + 1, PumpMode.Passthrough(nextAlive))
                      }

                    case other =>
                      Pull.eval(fill.abort(removeEntry) *> sendLeader(leaderChan, other, alive)).flatMap { nextAlive =>
                        step(idx + 1, PumpMode.Passthrough(nextAlive))
                      }

          step(0, PumpMode.Filling(leaderAlive)).flatMap:
            case PumpMode.Filling(nextAlive) => pumpFilling(rest, leaderChan, nextAlive)
            case PumpMode.Passthrough(true)  => pumpRaw(rest, leaderChan)
            case PumpMode.Passthrough(false) => Pull.done
        case None =>
          Pull.done

    val startProducer: IO[(Channel[IO, LeaderMsg], FiberIO[Unit])] =
      Channel.bounded[IO, LeaderMsg](LeaderChannelCapacity).flatMap { leaderChan =>
        val producer =
          pumpFilling(inner(req), leaderChan, leaderAlive = true).stream.compile.drain
            .handleErrorWith { err =>
              fill.abort(removeEntry) *> leaderChan.send(LeaderMsg.Error(err)).void
            }
            .guarantee(fill.abort(removeEntry) *> leaderChan.close.void)

        spawn(producer).map((leaderChan, _))
      }

    val releaseConsumer: ((Channel[IO, LeaderMsg], FiberIO[Unit])) => IO[Unit] = { case (leaderChan, fiber) =>
      leaderChan.close *>
        fill.shouldCancelOnLeaderLeave.flatMap { shouldCancel =>
          if shouldCancel then fill.abort(removeEntry) *> fiber.cancel
          else IO.unit
        }
    }

    Stream.bracket(startProducer)(releaseConsumer).flatMap { (leaderChan, _) =>
      leaderChan.stream.flatMap:
        case LeaderMsg.Data(chunk) => Stream.chunk(chunk)
        case LeaderMsg.Error(err)  => Stream.raiseError[IO](err)
    }

  /**
   * Accumulate frame bytes per response object up to `cache.maxBytes`; on BodyEnd, store the flat
   * chunk in the cache keyed by the corresponding miss request. Responses exceeding `cache.maxBytes`
   * drop the accumulator immediately and keep streaming without caching.
   */
  private def intercept(
      missByID: Map[RequestID, WireRequest],
      metadata: Map[String, String]
  ): Pipe[IO, ResponseFrame, ResponseFrame] =
    if !shouldStore then identity
    else
      val maxBytes = cache.maxBytes

      def go(s: Stream[IO, ResponseFrame], acc: Chunk[Byte], tooLarge: Boolean): Pull[IO, ResponseFrame, Unit] =
        s.pull.uncons.flatMap:
          case Some((chunk, rest)) if chunk.isEmpty =>
            go(rest, acc, tooLarge)
          case Some((chunk, rest)) =>
            def step(
                idx: Int,
                curAcc: Chunk[Byte],
                curTooLarge: Boolean
            ): Pull[IO, ResponseFrame, (Chunk[Byte], Boolean)] =
              if idx >= chunk.size then Pull.pure((curAcc, curTooLarge))
              else
                chunk(idx) match
                  case h: ResponseFrame.Header =>
                    if curTooLarge || curAcc.size.toLong + h.chunk.size > maxBytes then step(idx + 1, Chunk.empty, true)
                    else step(idx + 1, curAcc ++ h.chunk, false)
                  case b: ResponseFrame.Body =>
                    if curTooLarge || curAcc.size.toLong + b.chunk.size > maxBytes then step(idx + 1, Chunk.empty, true)
                    else step(idx + 1, curAcc ++ b.chunk, false)
                  case e: ResponseFrame.BodyEnd =>
                    val cacheOp =
                      if curTooLarge || curAcc.size.toLong + e.chunk.size > maxBytes then IO.unit
                      else
                        val allBytes = curAcc ++ e.chunk
                        e.id.flatMap(ctx => missByID.get(ctx.value).map(ctx -> _)) match
                          case Some((ctx, wr)) =>
                            storeIfEnabled(keyFor(wr, metadata), allBytes.toArray, wr, ctx, e.metadata)
                          case None => IO.unit
                    Pull.eval(cacheOp) >> step(idx + 1, Chunk.empty, false)
                  case _ =>
                    step(idx + 1, Chunk.empty, false)

            step(0, acc, tooLarge).flatMap: (nextAcc, nextTooLarge) =>
              Pull.output(chunk) >> go(rest, nextAcc, nextTooLarge)
          case None => Pull.done

      s => go(s, Chunk.empty, tooLarge = false).stream

  override def healthCheck: Check = inner.healthCheck

  override def dependencies: Map[String, Remote] = Map("cached" -> inner)

object Cached:

  private val LeaderChannelCapacity: Int = 16

  private enum LeaderMsg:
    case Data(chunk: Chunk[ResponseFrame])
    case Error(err: Throwable)

  private enum Claim:
    case Leader(fill: StreamingFill)
    case Joined(fill: StreamingFill)
    case JustCompleted

  private enum PumpMode:
    case Filling(leaderAlive: Boolean)
    case Passthrough(leaderAlive: Boolean)

  def resource(
      inner: Remote,
      cache: ResponseCache,
      ttl: FiniteDuration,
      name: String,
      instruments: Instruments = Instruments.noop
  ): Resource[IO, Cached] =
    Supervisor[IO](await = false).map(sup => new Cached(inner, cache, ttl, name, instruments, Some(sup)))
