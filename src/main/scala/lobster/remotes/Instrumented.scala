// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.*
import cats.syntax.all.*
import fs2.Pull
import fs2.Stream
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.Attributes
import org.typelevel.otel4s.metrics.Meter
import scala.annotation.tailrec
import scribe.cats.io.*

enum Layer:
  case Frontend, Backend, Store

  def value: String = this match
    case Frontend => "frontend"
    case Backend  => "backend"
    case Store    => "store"

case class Instrumented(name: String, layer: Layer, instruments: Instruments, downstream: Remote) extends Remote {
  private def methodAttribute(req: RPCRequest, id: RequestID): Attribute[String] =
    Attribute("method", req.byID.get(id).fold("unknown")(_.method.value))

  private val recordIncoming: RPCRequest => IO[Unit] =
    val attrs = Attributes(Attribute("remote.name", name), Attribute("layer", layer.value))
    req => instruments.incomingRequestCount.inc(attrs + req.userAgent.attribute)

  private val recordBatch: Resource[IO, Unit] =
    instruments.recordBatch(Attribute("remote.name", name), Attribute("layer", layer.value))

  private val recordSuccess: (RPCRequest, RequestID, Long) => IO[Unit] =
    val base    = Attributes(Attribute("remote.name", name), Attribute("layer", layer.value))
    val success = base + Instrumented.successTrue
    layer match
      case Layer.Frontend =>
        (req, id, bytes) =>
          val methodAttr = methodAttribute(req, id)
          instruments.requestCount.inc(success + methodAttr) *>
            instruments.responseBytes.record(bytes, base + methodAttr)
      case Layer.Backend | Layer.Store =>
        (req, id, _) => instruments.requestCount.inc(success + methodAttribute(req, id))

  private val recordError: (RPCRequest, RequestID) => IO[Unit] =
    val attrs = Attributes(Attribute("remote.name", name), Attribute("layer", layer.value), Instrumented.successFalse)
    (req, id) => instruments.requestCount.inc(attrs + methodAttribute(req, id))

  private val trackFrames: (RPCRequest, Stream[IO, ResponseFrame]) => Stream[IO, ResponseFrame] =
    layer match
      case Layer.Frontend =>
        (req, stream) =>
          def go(s: Stream[IO, ResponseFrame], pendingBytes: Long): Pull[IO, ResponseFrame, Unit] =
            s.pull.uncons.flatMap:
              case None                => Pull.done
              case Some((chunk, tail)) =>
                val len = chunk.size
                @tailrec
                def loop(idx: Int, pending: Long, actions: List[IO[Unit]]): Pull[IO, ResponseFrame, Unit] =
                  if idx == len then Instrumented.evalActions(actions, Pull.output(chunk) >> go(tail, pending))
                  else
                    val frame = chunk(idx)
                    val next  = pending + frame.byteSize
                    frame match
                      case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _) =>
                        loop(idx + 1, 0L, recordSuccess(req, ctx.value, next) :: actions)
                      case ResponseFrame.BodyEnd(_, IDContext.Absent, _) =>
                        loop(idx + 1, 0L, actions)
                      case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, _) =>
                        loop(idx + 1, 0L, recordError(req, ctx.value) :: actions)
                      case ResponseFrame.ErrorBodyEnd(_, IDContext.Absent, _) =>
                        loop(idx + 1, 0L, recordError(req, RequestID.Num(0)) :: actions)
                      case _ =>
                        loop(idx + 1, next, actions)
                loop(0, pendingBytes, Nil)
          go(stream, 0L).stream

      case Layer.Backend | Layer.Store =>
        (req, stream) =>
          def go(s: Stream[IO, ResponseFrame]): Pull[IO, ResponseFrame, Unit] =
            s.pull.uncons.flatMap:
              case None                => Pull.done
              case Some((chunk, tail)) =>
                val len = chunk.size
                @tailrec
                def loop(idx: Int, actions: List[IO[Unit]]): Pull[IO, ResponseFrame, Unit] =
                  if idx == len then Instrumented.evalActions(actions, Pull.output(chunk) >> go(tail))
                  else
                    chunk(idx) match
                      case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _) =>
                        loop(idx + 1, recordSuccess(req, ctx.value, 0L) :: actions)
                      case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, _) =>
                        loop(idx + 1, recordError(req, ctx.value) :: actions)
                      case ResponseFrame.ErrorBodyEnd(_, IDContext.Absent, _) =>
                        loop(idx + 1, recordError(req, RequestID.Num(0)) :: actions)
                      case _ =>
                        loop(idx + 1, actions)
                loop(0, Nil)
          go(stream).stream

  def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    Stream.eval(recordIncoming(req)) >>
      Stream.resource(recordBatch) >>
      trackFrames(req, downstream(req))

  override def healthCheck: Check = downstream.healthCheck

  override def dependencies: Map[String, Remote] = Map("instrumented" -> downstream)
}

object Instrumented {
  private val successTrue  = Attribute("success", true)
  private val successFalse = Attribute("success", false)

  private def evalActions(
      actions: List[IO[Unit]],
      emit: Pull[IO, ResponseFrame, Unit]
  ): Pull[IO, ResponseFrame, Unit] =
    actions match
      case Nil         => emit
      case only :: Nil => Pull.eval(only) >> emit
      case many        => Pull.eval(many.reverse.sequence_) >> emit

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
