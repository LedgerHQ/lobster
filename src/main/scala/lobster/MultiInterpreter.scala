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

class MultiInterpreter(meter: Meter[IO], cache: ResponseCache) {

  def run(desc: TopologyDesc.Multi): Eff[Map[Uri.Path, Remote]] =
    desc.frontends.toList
      .traverse: (name, frontend) =>
        SimpleInterpreter(meter, cache)
          .runAndInstrument(name, frontend.remote, desc.backends)
          .tupleLeft(frontend.path)
      .map: frontends =>
        frontends.toMap

  def runA(desc: TopologyDesc.Multi): Resource[IO, Map[Uri.Path, Remote]] =
    run(desc).runA(Map.empty)
}
