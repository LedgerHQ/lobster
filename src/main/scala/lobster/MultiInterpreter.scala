// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import lobster.cache.ResponseCache
import lobster.desc.TopologyDesc
import org.http4s.Uri
import org.typelevel.otel4s.metrics.Meter
import scala.util.matching.Regex

final case class Frontend(
    remote: Remote,
    logMethodPattern: Option[Regex]
)

class MultiInterpreter(meter: Meter[IO], cache: ResponseCache) {

  def run(desc: TopologyDesc): Eff[Map[Uri.Path, Frontend]] =
    desc.frontends.toList
      .traverse: (name, frontend) =>
        val pattern = frontend.logRpcError.map(l => new Regex(l.method))
        SimpleInterpreter(meter, cache)
          .runAndInstrument(name, frontend.remote, desc.backends)
          .map(remote => frontend.path -> Frontend(remote, pattern))
      .map(_.toMap)

  def runA(desc: TopologyDesc): Resource[IO, Map[Uri.Path, Frontend]] =
    run(desc).runA(Map.empty)
}
