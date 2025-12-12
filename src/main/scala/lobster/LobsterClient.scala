// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import fs2.io.net.tls.TLSContext
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration

object LobsterClient {
  def of(
      maxTotalConnections: Int = 400,
      maxConnectionsPerHost: Int = 400,
      ignoreInvalidCert: Boolean = false,
      timeoutOpt: Option[FiniteDuration] = None
  ): Resource[IO, Client[IO]] = {
    val builder = EmberClientBuilder
      .default[IO]
      .withMaxTotal(maxTotalConnections)
      .withMaxPerKey(_ => maxConnectionsPerHost)

    val builderWithTimeout = timeoutOpt match {
      case Some(value) =>
        builder
          .withTimeout(value)
          .withIdleConnectionTime(value.plus(1.seconds))
      case None => builder
    }

    if ignoreInvalidCert then
      TLSContext.Builder.forAsync[IO].insecureResource.flatMap { tlsContext =>
        builderWithTimeout.withTLSContext(tlsContext).build
      }
    else builderWithTimeout.build
  }

}
