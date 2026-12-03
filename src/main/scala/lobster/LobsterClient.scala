// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import fs2.io.net.SocketOption
import fs2.io.net.tls.TLSContext
import org.http4s.client.Client
import org.http4s.ember.client.EmberClient
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration

object LobsterClient {
  def of(
      meter: Meter[IO],
      name: String,
      maxTotalConnections: Int = 400,
      maxConnectionsPerHost: Int = 400,
      ignoreInvalidCert: Boolean = false,
      timeoutOpt: Option[FiniteDuration] = None
  ): Resource[IO, Client[IO]] = {
    val builder = EmberClientBuilder
      .default[IO]
      .withMaxTotal(maxTotalConnections)
      .withMaxPerKey(_ => maxConnectionsPerHost)
      .withAdditionalSocketOptions(List(SocketOption.noDelay(true)))

    val builderWithTimeout = timeoutOpt match {
      case Some(value) =>
        builder
          .withTimeout(value)
          .withIdleConnectionTime(value.plus(1.seconds))
      case None => builder
    }

    val rawClient =
      if ignoreInvalidCert then
        TLSContext.Builder.forAsync[IO].insecureResource.flatMap { tlsContext =>
          builderWithTimeout.withTLSContext(tlsContext).build
        }
      else builderWithTimeout.build

    val nameAttr = Attribute("remote.name", name)

    // INCIDENT measurement: count client.run connections currently CHECKED OUT (acquired but not
    // released). Healthy pools return this to ~0 at low traffic; a floor that ratchets up = leaked
    // connections/permits for this backend (the data-plane-wedge precursor). Pure instrumentation.
    for
      client   <- rawClient
      inflight <- Resource.eval(IO.ref(0L))
      _        <- meter
        .observableGauge[Long]("lobster_remote_http_pool_connections")
        .withDescription("Total number of connections currently held in the ember pool per remote")
        .withUnit("{connection}")
        .createWithCallback(m =>
          client.asInstanceOf[EmberClient[IO]].state.flatMap { (total, _) => m.record(total.toLong, nameAttr) }
        )
      _ <- meter
        .observableGauge[Long]("lobster_remote_http_inflight")
        .withDescription(
          "client.run connections checked out (acquired but not released) per remote. " +
            "A floor ratcheting up at low traffic = leaked connections/permits."
        )
        .withUnit("{connection}")
        .createWithCallback(m => inflight.get.flatMap(v => m.record(v, nameAttr)))
    yield Client[IO] { req =>
      client.run(req).flatMap { resp =>
        Resource
          .make(inflight.update(_ + 1L))(_ => inflight.update(_ - 1L))
          .map(_ => resp)
      }
    }
  }
}
