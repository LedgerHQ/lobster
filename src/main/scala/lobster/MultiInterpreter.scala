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

final case class FrontendRuntime(
    remote: Remote,
    logErroredRpcMethodPattern: List[Regex]
)

class MultiInterpreter(meter: Meter[IO], cache: ResponseCache) {

  def run(desc: TopologyDesc): Eff[Map[Uri.Path, FrontendRuntime]] =
    desc.frontends.toList
      .traverse: (name, frontend) =>
        val patterns = frontend.logErroredRpcMethodPattern.map(new Regex(_))
        SimpleInterpreter(meter, cache)
          .runAndInstrument(name, frontend.remote, desc.backends)
          .map(remote => frontend.path -> FrontendRuntime(remote, patterns))
      .map(_.toMap)

  def runA(desc: TopologyDesc): Resource[IO, Map[Uri.Path, FrontendRuntime]] =
    run(desc).runA(Map.empty)
}
