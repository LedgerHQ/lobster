// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Clock
import cats.effect.IO
import cats.effect.Ref
import cats.effect.std.Random
import cats.syntax.all.*
import fs2.Pull
import fs2.Stream
import scala.concurrent.duration.*

/**
 * Latency- and load-aware [[LoadBalancerStrategy]] implementing Power-of-Two-Choices (P2C) with
 * Peak EWMA cost estimation (`latency * (inFlight + 1)`), following Linkerd / Finagle / Tower.
 *
 * Smoothly steers traffic away from slow or congested peers without fixed latency thresholds or
 * hard 0/1 cutoffs, while respecting each peer's [[Check]].
 *
 * Latency is measured as TTFB (time from dispatch to the first response chunk) so slow downstream
 * consumers applying backpressure do not inflate a peer's latency estimate, while `inFlight` stays
 * incremented until the response stream completes.
 */
class PeakEwma private (
    peers: Vector[PeakEwma.ObservedPeer],
    decayNanos: Double,
    random: Random[IO],
    isFailure: ErrorContext => Boolean
) extends LoadBalancerStrategy:

  override val remotes: Iterable[Remote] = peers.map(_.remote)

  private[remotes] def peerStates: IO[Vector[PeakEwma.PeerState]] = peers.traverse(_.state)

  override def select: IO[Option[RPCRequest => Stream[IO, ResponseFrame]]] =
    healthyPeers.flatMap:
      case Vector()    => None.pure
      case Vector(one) => Some(dispatch(one)).pure
      case healthy     => pickBestOfTwo(healthy).map(peer => Some(dispatch(peer)))

  private def healthyPeers: IO[Vector[PeakEwma.ObservedPeer]] =
    peers.traverseFilter(peer => peer.remote.healthCheck.get.map(b => Option.when(b)(peer)))

  // P2C 2-choice selection:
  // https://github.com/tower-rs/tower/blob/df06d70dbea345facbffb5881fe8647f53bf424d/tower/src/balance/p2c/service.rs#L165-L189
  private def pickBestOfTwo(healthy: Vector[PeakEwma.ObservedPeer]): IO[PeakEwma.ObservedPeer] =
    for
      i    <- random.nextIntBounded(healthy.size)
      jRaw <- random.nextIntBounded(healthy.size - 1)
      j = if jRaw >= i then jRaw + 1 else jRaw
      nowNs <- Clock[IO].monotonic.map(_.toNanos)
      costI <- healthy(i).cost(nowNs, decayNanos)
      costJ <- healthy(j).cost(nowNs, decayNanos)
    yield if costI <= costJ then healthy(i) else healthy(j)

  override def dependencies: Map[String, Remote] =
    peers.zipWithIndex.map { case (peer, idx) => s"Peer ${idx + 1}" -> peer.remote }.toMap

  private val nowNanos: IO[Long] = Clock[IO].monotonic.map(_.toNanos)

  private def dispatch(peer: PeakEwma.ObservedPeer)(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream
      .eval(Ref.of[IO, Option[PeakEwma.ReleaseOutcome]](None))
      .flatMap: outcomeRef =>
        Stream
          .bracketCase(nowNanos.flatTap(_ => peer.acquire))((_, exitCase) => releasePeer(peer, outcomeRef, exitCase))
          .flatMap(startNs => observeStream(peer.remote(req), startNs, outcomeRef))

  private def releasePeer(
      peer: PeakEwma.ObservedPeer,
      outcomeRef: Ref[IO, Option[PeakEwma.ReleaseOutcome]],
      exitCase: cats.effect.Resource.ExitCase
  ): IO[Unit] =
    for
      endNs   <- nowNanos
      outcome <- exitCase match
        case cats.effect.Resource.ExitCase.Canceled   => IO.pure(PeakEwma.ReleaseOutcome.Canceled)
        case cats.effect.Resource.ExitCase.Errored(_) => IO.pure(PeakEwma.ReleaseOutcome.Failed)
        case cats.effect.Resource.ExitCase.Succeeded  => outcomeRef.get.map(_.getOrElse(PeakEwma.ReleaseOutcome.Failed))
      _ <- peer.release(outcome, endNs, decayNanos)
    yield ()

  private def observeStream(
      stream: Stream[IO, ResponseFrame],
      startNs: Long,
      outcomeRef: Ref[IO, Option[PeakEwma.ReleaseOutcome]]
  ): Stream[IO, ResponseFrame] =
    def loop(s: Stream[IO, ResponseFrame], firstByteNs: Option[Long], failed: Boolean): Pull[IO, ResponseFrame, Unit] =
      s.pull.uncons.flatMap:
        case None =>
          Pull.eval(recordResult(startNs, firstByteNs, failed, outcomeRef))
        case Some((chunk, tail)) if chunk.isEmpty =>
          loop(tail, firstByteNs, failed)
        case Some((chunk, tail)) =>
          val nextFailed = failed || chunk.exists(isFailureFrame)
          firstByteNs match
            case None    => Pull.eval(nowNanos).flatMap(t => Pull.output(chunk) >> loop(tail, Some(t), nextFailed))
            case Some(_) => Pull.output(chunk) >> loop(tail, firstByteNs, nextFailed)

    loop(stream, firstByteNs = None, failed = false).stream

  private def recordResult(
      startNs: Long,
      firstByteNs: Option[Long],
      failed: Boolean,
      outcomeRef: Ref[IO, Option[PeakEwma.ReleaseOutcome]]
  ): IO[Unit] =
    if failed then outcomeRef.set(Some(PeakEwma.ReleaseOutcome.Failed))
    else
      firstByteNs
        .fold(nowNanos)(IO.pure)
        .flatMap: endNs =>
          val ttfb = math.max(1.0, (endNs - startNs).toDouble)
          outcomeRef.set(Some(PeakEwma.ReleaseOutcome.Succeeded(ttfb)))

  private def isFailureFrame(frame: ResponseFrame): Boolean = frame match
    case ResponseFrame.ErrorBodyEnd(_, _, err) => isFailure(err)
    case _                                     => false

object PeakEwma:

  // Large penalty (~11.5 days in nanos) applied to an unobserved peer while its first probe is
  // in flight, preventing a burst of concurrent requests from flooding a cold peer.
  private val UnobservedPenalty: Double = 1e15

  private[remotes] enum ReleaseOutcome:
    case Succeeded(latencyNanos: Double)
    case Failed
    case Canceled

  private[remotes] final case class PeerState(
      inFlight: Long,
      latencyNanos: Double,
      updatedAtNanos: Long,
      observed: Boolean
  )

  /**
   * Pairs a candidate [[Remote]] with its live load (`inFlight`) and recent latency estimate.
   * `PeakEwma` creates one `ObservedPeer` per remote in the pool to compute routing cost and track
   * response latency on each request.
   */
  private[remotes] final class ObservedPeer(
      val remote: Remote,
      stateRef: Ref[IO, PeerState]
  ):
    private[remotes] def state: IO[PeerState] = stateRef.get
    def acquire: IO[Unit]                     =
      stateRef.update(st => st.copy(inFlight = st.inFlight + 1L))

    // Cold-start single probe (Finagle) + Peak EWMA cost = decayedLatency * (inFlight + 1):
    // https://github.com/twitter/finagle/blob/ca472deb355c7d3b8d7eb077223991e8c8f4ad8b/finagle-core/src/main/scala/com/twitter/finagle/loadbalancer/PeakEwma.scala#L73-L78
    // https://github.com/tower-rs/tower/blob/df06d70dbea345facbffb5881fe8647f53bf424d/tower/src/load/peak_ewma.rs#L137-L152
    def cost(nowNanos: Long, decayNanos: Double): IO[Double] =
      stateRef.get.map: st =>
        val pending = math.max(0L, st.inFlight)
        if !st.observed then if pending == 0L then 0.0 else PeakEwma.UnobservedPenalty + pending.toDouble
        else
          val elapsed  = math.max(0.0, (nowNanos - st.updatedAtNanos).toDouble)
          val estimate = st.latencyNanos * math.exp(-elapsed / decayNanos)
          estimate * (pending + 1L).toDouble

    // Peak EWMA update (jump immediately on spike, gradually forget old spikes on faster responses):
    // https://github.com/tower-rs/tower/blob/df06d70dbea345facbffb5881fe8647f53bf424d/tower/src/load/peak_ewma.rs#L253-L279
    // https://github.com/twitter/finagle/blob/ca472deb355c7d3b8d7eb077223991e8c8f4ad8b/finagle-core/src/main/scala/com/twitter/finagle/loadbalancer/PeakEwma.scala#L54-L67
    def release(outcome: PeakEwma.ReleaseOutcome, nowNanos: Long, decayNanos: Double): IO[Unit] =
      stateRef.update: st =>
        val nextInFlight = math.max(0L, st.inFlight - 1L)
        val nextUpdated  =
          if !st.observed then nowNanos
          else if nowNanos - st.updatedAtNanos > 0L then nowNanos
          else st.updatedAtNanos
        outcome match
          case PeakEwma.ReleaseOutcome.Canceled =>
            // Client canceled before completion: release inFlight without penalizing or observing the peer.
            st.copy(inFlight = nextInFlight)
          case PeakEwma.ReleaseOutcome.Failed =>
            // Penalize any failed request (cold or already observed) with at least `decayNanos`
            // so a fast-failing peer never decays toward 0 and wins duels while still decaying
            // over `decay` to allow re-probing later.
            PeerState(
              inFlight = nextInFlight,
              latencyNanos = if st.observed then math.max(st.latencyNanos, decayNanos) else decayNanos,
              updatedAtNanos = nextUpdated,
              observed = true
            )
          case PeakEwma.ReleaseOutcome.Succeeded(latency) =>
            val nextLatency =
              if !st.observed || latency > st.latencyNanos then latency
              else
                val elapsed = math.max(0.0, (nowNanos - st.updatedAtNanos).toDouble)
                val weight  = math.exp(-elapsed / decayNanos)
                st.latencyNanos * weight + latency * (1.0 - weight)
            PeerState(
              inFlight = nextInFlight,
              latencyNanos = nextLatency,
              updatedAtNanos = nextUpdated,
              observed = true
            )

  /**
   * Creates a [[PeakEwma]] strategy for the given pool of remotes.
   *
   * @param remotes
   *   candidate remotes in the pool.
   * @param decay
   *   how long an old latency spike takes to fade out. Latency jumps up immediately when a peer
   *   slows down, then gradually drops back over this window as faster responses arrive (or while
   *   the peer is idle, so a recovered peer eventually gets traffic again).
   * @param isFailure
   *   classifies which error responses should be treated as failures so their latency is penalized
   *   (defaults to HTTP 4xx/5xx and transport errors; can also match JSON-RPC error codes or
   *   messages).
   */
  def make(
      remotes: List[Remote],
      decay: FiniteDuration = 10.seconds,
      isFailure: ErrorContext => Boolean = ErrorContext.isUpstreamFailure
  ): IO[PeakEwma] =
    val decayNs = math.max(1.0, decay.toNanos.toDouble)
    for
      random <- Random.scalaUtilRandom[IO]
      peers  <- remotes.toVector.traverse: remote =>
        Ref
          .of[IO, PeerState](
            PeerState(
              inFlight = 0L,
              latencyNanos = 0.0,
              updatedAtNanos = 0L,
              observed = false
            )
          )
          .map(ref => new ObservedPeer(remote, ref))
    yield new PeakEwma(peers, decayNs, random, isFailure)
