// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import lobster.desc.BackpressureStrategyDesc
import lobster.desc.StoreDesc
import lobster.desc.StoreStrategyDesc
import lobster.desc.TopologyDesc
import lobster.remotes.BackpressureInstruments
import lobster.remotes.Memory
import lobster.remotes.StoreBackpressure
import lobster.remotes.StoreStrategy
import lobster.remotes.TokenBucket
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

  private def buildStore(name: String, desc: StoreDesc): Resource[IO, StoreStrategy] =
    val storage: Resource[IO, StoreStrategy] = desc.strategy match
      case d: StoreStrategyDesc.Memory => Memory.resource(d, name = name, meter = meter)
    desc.backpressure match
      case None                                          => storage
      case Some(d: BackpressureStrategyDesc.TokenBucket) =>
        for
          store       <- storage
          limiter     <- TokenBucket.resource(d.capacity, d.refresh, name, meter)
          instruments <- Resource.eval(BackpressureInstruments.init(name, meter))
        yield StoreBackpressure(store, limiter, instruments)

  def run(desc: TopologyDesc): Eff[ResolvedFrontends] =
    val names  = desc.storeNames
    val stores = desc.stores.toList.filter((name, _) => names.contains(name)).traverse { (name, store) =>
      buildStore(name, store).tupleLeft(name)
    }
    Eff.fromResourceIO(stores).flatMap { shared =>
      val interpreter = SimpleInterpreter(meter, bufferLimit, shared.toMap)
      desc.frontends.toList
        .traverse: (name, frontend) =>
          val pattern = frontend.logRpcError.map(l => new Regex(l.method))
          interpreter
            .runAndInstrument(name, frontend.remote, desc.backends)
            .map(remote => frontend -> Frontend(remote, pattern))
        .map { built =>
          val http = built.collect { case (fd, f) if fd.httpPath.isDefined => fd.httpPath.get -> f }.toMap
          val ws   = built.collect { case (fd, f) if fd.wsPath.isDefined => fd.wsPath.get -> f }.toMap
          ResolvedFrontends(http, ws)
        }
    }

  def runA(desc: TopologyDesc): Resource[IO, ResolvedFrontends] =
    run(desc).runA(Map.empty)
}
