// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.effect.ResourceIO
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import lobster.streams.groupAdjacentWhen
import scala.concurrent.duration.*
import scribe.cats.io.*

private final case class ScoredCandidate(
    remote: Remote,
    hardHealthy: Boolean,
    softHealthy: Boolean,
    score: Double
)

/**
 * Health-aware pool [[Remote]] that ranks peers in the background from their [[Health]]
 * (availability + observed error/throttle rates and p90 latency) and optionally fails over
 * failed requests in score order up to `maxAttempts`.
 *
 * The hot path (`apply`) reads the pre-ranked peer vector via a single O(1) `Ref.get`.
 */
class SmartRouter private (
    remotes: Vector[Remote],
    maxAttempts: Int,
    nonFailoverErrorCodes: Set[Int],
    rankedRef: Ref[IO, Vector[Remote]]
) extends Remote:

  private val shouldFailover: ErrorContext => Boolean =
    if nonFailoverErrorCodes.isEmpty then _ => true
    else
      err =>
        err.code match
          case Some(code) => !nonFailoverErrorCodes.contains(code)
          case None       => true

  override val healthCheck: Check = Check.anyOf(remotes.map(_.healthCheck))

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(rankedRef.get)
      .flatMap: ordered =>
        val attempts = ordered.take(math.max(1, maxAttempts)).toList
        dispatch(req, attempts)

  private def dispatch(req: RPCRequest, candidates: List[Remote]): Stream[IO, ResponseFrame] =
    candidates match
      case Nil          => Remote.unavailable(req.body.parsed)
      case last :: Nil  => last(req)
      case head :: tail => failoverErrors(head(req), req, tail)

  private def failoverErrors(
      body: Stream[IO, ResponseFrame],
      req: RPCRequest,
      remaining: List[Remote]
  ): Stream[IO, ResponseFrame] =
    body
      .groupAdjacentWhen:
        case ResponseFrame.ErrorHeader(_, err)     => shouldFailover(err)
        case ResponseFrame.ErrorBody(_, err)       => shouldFailover(err)
        case ResponseFrame.ErrorBodyEnd(_, _, err) => shouldFailover(err)
        case _                                     => false
      .chunks
      .flatMap: chunk =>
        if chunk.forall(_.isLeft) then Stream.chunk(chunk.collect { case Left(frame) => frame })
        else
          Stream
            .chunk(chunk)
            .flatMap:
              case Left(frame)     => Stream.emit(frame)
              case Right(errChunk) =>
                val retries = errChunk.flatMap {
                  case ResponseFrame.ErrorBodyEnd(_, Some(ctx), _) => Chunk.from(req.byID.get(ctx.value))
                  case _                                           => Chunk.empty
                }
                if retries.isEmpty then Stream.chunk(errChunk)
                else
                  val failoverBody =
                    if retries.size == 1 then RequestBody.single(retries(0))
                    else RequestBody.fromChunk(retries)
                  Stream.exec(info(s"SmartRouter: ${retries.size} errors found, failing over to next ranked peer")) ++
                    dispatch(req.withBody(failoverBody), remaining)

  override def dependencies: Map[String, Remote] =
    remotes.zipWithIndex.map { case (remote, idx) => s"Peer ${idx + 1}" -> remote }.toMap

object SmartRouter:

  def make(
      remotes: List[Remote],
      maxErrorRate: Double = 0.5,
      maxThrottleRate: Double = 0.8,
      gracefulFallback: Boolean = true,
      maxAttempts: Int = 2,
      nonFailoverErrorCodes: Set[Int] = Set.empty,
      refreshInterval: FiniteDuration = 250.millis
  ): ResourceIO[SmartRouter] =
    val vec                               = remotes.toVector
    val computeRanked: IO[Vector[Remote]] =
      vec
        .traverse(_.healthCheck.health)
        .map(healths => rank(vec.zip(healths), maxErrorRate, maxThrottleRate, gracefulFallback))

    for
      initial   <- computeRanked.toResource
      rankedRef <- Ref.of[IO, Vector[Remote]](initial).toResource
      triggers = Stream(
        Stream.emits(vec.map(_.healthCheck.discrete.drop(1).void)).parJoinUnbounded,
        Stream.awakeEvery[IO](refreshInterval).void
      ).parJoinUnbounded
      _ <- triggers
        .evalMap(_ => computeRanked.flatMap(rankedRef.set))
        .compile
        .drain
        .background
        .void
    yield new SmartRouter(vec, maxAttempts, nonFailoverErrorCodes, rankedRef)

  private[remotes] def rank(
      candidates: Vector[(Remote, Health)],
      maxErrorRate: Double,
      maxThrottleRate: Double,
      gracefulFallback: Boolean
  ): Vector[Remote] =
    if candidates.isEmpty then Vector.empty
    else
      val scored = candidates.map: (remote, health) =>
        val errorRate    = health.traffic.fold(0.0)(_.errorRate)
        val throttleRate = health.traffic.fold(0.0)(_.throttleRate)
        val p90Latency   = health.traffic.fold(0L)(_.p90Ms)

        val softOk =
          health.up &&
            errorRate <= maxErrorRate &&
            throttleRate <= maxThrottleRate

        val penalty =
          errorRate * 100.0 +
            throttleRate * 50.0 +
            (p90Latency.toDouble / 1000.0)

        ScoredCandidate(remote, hardHealthy = health.up, softHealthy = softOk, score = penalty)

      val fullyHealthy = scored.filter(_.softHealthy).sortBy(_.score).map(_.remote)
      if fullyHealthy.nonEmpty then fullyHealthy
      else if gracefulFallback then scored.filter(_.hardHealthy).sortBy(_.score).map(_.remote)
      else Vector.empty
