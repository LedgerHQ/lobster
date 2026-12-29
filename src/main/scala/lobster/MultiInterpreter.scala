// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import lobster.desc.TopologyDesc
import org.http4s.Uri
import org.typelevel.otel4s.metrics.Meter
import scala.util.matching.Regex

final case class Frontend(
    remote: Remote,
    logMethodPattern: Option[Regex]
)

// A frontend declaring both httpPath and wsPath appears (same instance) in both maps.
final case class ResolvedFrontends(
    http: Map[Uri.Path, Frontend],
    ws: Map[Uri.Path, Frontend]
):
  def admin: Map[Uri.Path, Frontend] = http ++ ws

class MultiInterpreter(meter: Meter[IO], bufferLimit: ResponseBufferLimit = ResponseBufferLimit.default) {

  def run(desc: TopologyDesc): Eff[ResolvedFrontends] =
    desc.frontends.toList
      .traverse: (name, frontend) =>
        val pattern = frontend.logRpcError.map(l => new Regex(l.method))
        SimpleInterpreter(meter, bufferLimit)
          .runAndInstrument(name, frontend.remote, desc.backends, frontend.exposeMetadata)
          .map(remote => frontend -> Frontend(remote, pattern))
      .map { built =>
        val http = built.collect { case (fd, f) if fd.httpPath.isDefined => fd.httpPath.get -> f }.toMap
        val ws   = built.collect { case (fd, f) if fd.wsPath.isDefined => fd.wsPath.get -> f }.toMap
        ResolvedFrontends(http, ws)
      }

  def runA(desc: TopologyDesc): Resource[IO, ResolvedFrontends] =
    run(desc).runA(Map.empty)
}
