// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import lobster.cache.ResponseCache
import lobster.desc.CacheDesc
import lobster.desc.StoreDesc
import lobster.desc.TopologyDesc
import lobster.postgres.PostgresCache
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

class MultiInterpreter(meter: Meter[IO], cacheDesc: CacheDesc) {

  def run(desc: TopologyDesc): Eff[ResolvedFrontends] =
    val stores = desc.stores.toList.traverse((name, store) => open(name, store).tupleLeft(name)).map(_.toMap)
    Eff.fromResourceIO((ResponseCache.of(cacheDesc), stores).tupled).flatMap { (memory, stores) =>
      desc.frontends.toList
        .traverse: (name, frontend) =>
          val pattern = frontend.logRpcError.map(l => new Regex(l.method))
          SimpleInterpreter(meter, memory, stores)
            .runAndInstrument(name, frontend.remote, desc.backends, frontend.exposeMetadata)
            .map(remote => frontend -> Frontend(remote, pattern))
        .map { built =>
          val http = built.collect { case (fd, f) if fd.httpPath.isDefined => fd.httpPath.get -> f }.toMap
          val ws   = built.collect { case (fd, f) if fd.wsPath.isDefined => fd.wsPath.get -> f }.toMap
          ResolvedFrontends(http, ws)
        }
    }

  private def open(name: String, desc: StoreDesc): Resource[IO, ResponseCache] = desc match
    case pg: StoreDesc.Postgresql => PostgresCache.resource(name, pg)

  def runA(desc: TopologyDesc): Resource[IO, ResolvedFrontends] =
    run(desc).runA(Map.empty)
}
