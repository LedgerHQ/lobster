// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.Clock
import cats.effect.IO
import cats.effect.ResourceIO
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import io.circe.Json
import io.circe.parser.parse
import java.time.Instant
import scala.concurrent.duration.FiniteDuration

enum HeightDecoder:
  case Hex
  case IntNumber
  case StringInt

object HeightDecoder:
  def decode(json: Json, decoder: HeightDecoder): Option[Long] = decoder match
    case HeightDecoder.Hex =>
      json.asString.flatMap: raw =>
        val stripped = raw.stripPrefix("0x").stripPrefix("0X")
        scala.util.Try(java.lang.Long.parseUnsignedLong(stripped, 16)).toOption
    case HeightDecoder.IntNumber =>
      json.asNumber.flatMap(_.toLong)
    case HeightDecoder.StringInt =>
      json.asString.flatMap(s => scala.util.Try(s.toLong).toOption)

final case class NodeProbe(
    request: WireRequest,
    keyPath: List[String],
    parentPath: List[String],
    heightPath: List[String],
    heightDecoder: HeightDecoder
)

/**
 * Declarative, chain-agnostic JSON-RPC probe specification.
 *
 * Probes feed directly into the fixed [[Health]] vocabulary (`liveness` and `tip`) without
 * string labels coupling leaf probes to routing combinators.
 */
enum ProbeSpec:
  def period: FiniteDuration

  /**
   * Contiguous `(key, parent, height)` probe backed by `braid` (e.g. `eth_getBlockByNumber`).
   */
  case Forest(
      period: FiniteDuration,
      openProbe: NodeProbe,
      sealedProbe: Option[NodeProbe] = None,
      window: Long = 128L
  )

  /**
   * Scalar monotonic tip-height probe (e.g. Solana `getSlot`, Bitcoin `getblockcount`).
   */
  case Height(
      period: FiniteDuration,
      request: WireRequest,
      valuePath: List[String],
      decoder: HeightDecoder
  )

  /**
   * Readiness probe checking an expected JSON value (e.g. `eth_syncing == false`, `getHealth == "ok"`).
   */
  case Readiness(
      period: FiniteDuration,
      request: WireRequest,
      valuePath: List[String],
      expected: Json
  )

private final case class ProbeState(
    tip: Option[TipObs] = None,
    readiness: Map[Int, (Boolean, Instant)] = Map.empty
)

/**
 * Single-writer observer [[Remote]] that polls declarative JSON-RPC [[ProbeSpec]]s directly via
 * `child(probeReq)` and monotonically enriches `child.healthCheck` with [[TipObs]] and
 * readiness [[Liveness.Probe]] observations.
 */
class ObservationProbeRemote private (
    child: Remote,
    stateRef: SignallingRef[IO, ProbeState]
) extends Remote:

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] = child(req)

  override val healthCheck: Check =
    (child.healthCheck, stateRef).mapN: (base, state) =>
      val withReadiness =
        if state.readiness.isEmpty then base
        else
          val up        = state.readiness.values.forall(_._1)
          val checkedAt = state.readiness.values.map(_._2).maxOption
          base.withProbe(up, checkedAt)
      state.tip.fold(withReadiness)(withReadiness.withTip)

  override def dependencies: Map[String, Remote] = Map("Observed" -> child)

object ObservationProbeRemote:

  def resource(
      child: Remote,
      probes: List[ProbeSpec]
  ): ResourceIO[ObservationProbeRemote] =
    for
      remoteId <- RemoteId.fresh.toResource
      stateRef <- SignallingRef.of[IO, ProbeState](ProbeState()).toResource
      _        <- probes.zipWithIndex.traverse_ { case (spec, idx) =>
        pollOnce(remoteId, child, idx, spec, stateRef).attempt.void
          .andWait(spec.period)
          .foreverM
          .background
          .void
      }
    yield new ObservationProbeRemote(child, stateRef)

  private[remotes] def pollOnce(
      remoteId: RemoteId,
      child: Remote,
      probeIdx: Int,
      spec: ProbeSpec,
      stateRef: SignallingRef[IO, ProbeState]
  ): IO[Unit] =
    spec match
      case f: ProbeSpec.Forest =>
        for
          openJson   <- callJson(child, f.openProbe.request)
          sealedJson <- f.sealedProbe.flatTraverse(p => callJson(child, p.request))
          now        <- Clock[IO].realTimeInstant
          openObs = openJson
            .flatMap(extractNode(_, f.openProbe))
            .map((key, parent, height) => TipObs.singleOpen(remoteId, key, parent, height, now))
          sealedObs = (f.sealedProbe, sealedJson).tupled
            .flatMap((p, json) => extractNode(json, p))
            .map((key, parent, height) => TipObs.singleSealed(remoteId, key, parent, height))
          combined = List(openObs, sealedObs).flatten.reduceOption(_.merge(_))
          _ <- combined.traverse_ { delta =>
            stateRef.update: current =>
              val next = current.tip match
                case Some(prev: TipObs.Forest) => prev.merge(delta).bounded(f.window)
                case _                         => delta.bounded(f.window)
              current.copy(tip = Some(next))
          }
        yield ()

      case h: ProbeSpec.Height =>
        for
          json <- callJson(child, h.request)
          now  <- Clock[IO].realTimeInstant
          value = json.flatMap(followPath(_, h.valuePath)).flatMap(HeightDecoder.decode(_, h.decoder))
          _ <- value.traverse_ { height =>
            val delta = TipObs.singleHeight(remoteId, height, now)
            stateRef.update: current =>
              val next = current.tip match
                case Some(prev: TipObs.Height) => prev.merge(delta)
                case _                         => delta
              current.copy(tip = Some(next))
          }
        yield ()

      case r: ProbeSpec.Readiness =>
        for
          json <- callJson(child, r.request)
          now  <- Clock[IO].realTimeInstant
          ok = json.flatMap(followPath(_, r.valuePath)).contains(r.expected)
          _ <- stateRef.update(s => s.copy(readiness = s.readiness.updated(probeIdx, (ok, now))))
        yield ()

  private def callJson(child: Remote, wireReq: WireRequest): IO[Option[Json]] =
    val rpcReq = RPCRequest(body = WireBody.Built(RequestBody.single(wireReq)))
    child(rpcReq).compile.toVector.attempt
      .map:
        case Left(_)       => None
        case Right(frames) =>
          if frames.exists(_.isError) then None
          else
            val bytes = frames.flatMap(_.bytes.toArray).toArray
            parse(new String(bytes, "UTF-8")).toOption

  private[remotes] def followPath(json: Json, path: List[String]): Option[Json] =
    path.foldLeft(Option(json))((cur, field) => cur.flatMap(_.hcursor.downField(field).focus))

  private[remotes] def extractNode(json: Json, probe: NodeProbe): Option[(String, String, Long)] =
    for
      key    <- followPath(json, probe.keyPath).flatMap(_.asString)
      parent <- followPath(json, probe.parentPath).flatMap(_.asString)
      height <- followPath(json, probe.heightPath).flatMap(HeightDecoder.decode(_, probe.heightDecoder))
    yield (key, parent, height)
