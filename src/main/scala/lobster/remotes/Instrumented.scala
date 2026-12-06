// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.*
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter
import scribe.cats.io.*

enum Layer:
  case Frontend, Backend

  def value: String = this match
    case Frontend => "frontend"
    case Backend  => "backend"

case class Instrumented(name: String, layer: Layer, instruments: Instruments, downstream: Remote) extends Remote {
  private val nameAttribute  = Attribute("remote.name", name)
  private val layerAttribute = Attribute("layer", layer.value)
  private val isFrontend     = layer == Layer.Frontend

  private def methodAttribute(req: RPCRequest, id: RequestID): Attribute[String] =
    Attribute("method", req.byID.get(id).fold("unknown")(_.method.value))

  private def updateMetrics(req: RPCRequest, id: RequestID, errored: Boolean): IO[Unit] =
    val successAttr = if errored then Instrumented.successFalse else Instrumented.successTrue
    instruments.requestCount.inc(nameAttribute, layerAttribute, methodAttribute(req, id), successAttr)

  private def recordEnd(req: RPCRequest, frame: ResponseFrame, bytes: Long): IO[Unit] =
    frame match
      case ResponseFrame.BodyEnd(_, Some(ctx), _) =>
        val methodAttr = methodAttribute(req, ctx.value)
        val count = instruments.requestCount.inc(nameAttribute, layerAttribute, methodAttr, Instrumented.successTrue)
        if isFrontend then count *> instruments.recordResponseBytes(bytes, nameAttribute, layerAttribute, methodAttr)
        else count
      case ResponseFrame.ErrorBodyEnd(_, ctx, _) =>
        updateMetrics(req, ctx.map(_.value).getOrElse(RequestID.Num(0)), errored = true)
      case _ => IO.unit

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream.eval(
      instruments.incomingRequestCount.inc(
        nameAttribute,
        layerAttribute,
        req.userAgent.attribute
      )
    ) >>
      Stream.resource(instruments.recordBatch(nameAttribute, layerAttribute)) >>
      Stream.suspend {
        // Sequential per-stream accumulator: avoids Ref[IO, Long] allocation and per-frame IO
        // on Header/Body frames, and skips byte counting entirely on Layer.Backend.
        var pendingBytes = 0L
        downstream(req).chunks.evalTap { (chunk: Chunk[ResponseFrame]) =>
          var idx                     = 0
          val len                     = chunk.size
          var actions: List[IO[Unit]] = Nil
          while idx < len do
            val frame = chunk(idx)
            if isFrontend then pendingBytes += frame.byteSize
            frame match
              case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd =>
                val bytes = pendingBytes
                pendingBytes = 0L
                actions = recordEnd(req, frame, bytes) :: actions
              case _ => ()
            idx += 1
          actions match
            case Nil         => IO.unit
            case only :: Nil => only
            case many        => many.reverse.sequence_
        }.unchunks
      }

  override def healthCheck: Check = downstream.healthCheck

  override def dependencies: Map[String, Remote] = Map("instrumented" -> downstream)
}

object Instrumented {
  private val successTrue  = Attribute("success", true)
  private val successFalse = Attribute("success", false)

  def init(meter: Meter[IO], name: String, layer: Layer, remote: Remote): Resource[IO, Remote] =
    for
      instruments <- Resource.eval(Instruments.init(meter))
      instr     = Instrumented(name, layer, instruments, remote)
      nameAttr  = Attribute("remote.name", name)
      layerAttr = Attribute("layer", layer.value)
      _ <- remote.healthCheck.discrete
        .evalMap(instruments.recordHealth(_, nameAttr, layerAttr))
        .compile
        .drain
        .handleErrorWith(err => error(s"[$name] health signal stream terminated unexpectedly: ${err.getMessage}", err))
        .background
    yield instr

}
