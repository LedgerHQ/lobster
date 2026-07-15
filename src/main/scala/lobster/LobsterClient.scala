// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import fs2.io.net.tls.TLSContext
import org.http4s.client.Client
import org.http4s.client.websocket.WSClient
import org.http4s.client.websocket.WSFrame
import org.http4s.ember.client.EmberClient
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.netty.client.NettyWSClientBuilder
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration
import scribe.cats.io.*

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
    val inflight = new java.util.concurrent.atomic.AtomicLong(0L)

    for
      client <- rawClient
      _      <- meter
        .observableGauge[Long]("lobster_remote_http_pool_connections")
        .withDescription("Total number of connections currently held in the ember pool per remote")
        .withUnit("{connection}")
        .createWithCallback(m =>
          client.asInstanceOf[EmberClient[IO]].state.flatMap { (total, _) => m.record(total.toLong, nameAttr) }
        )
      _      <- meter
        .observableGauge[Long]("lobster_remote_http_inflight")
        .withDescription(
          "client.run connections checked out (acquired but not released) per remote. " +
            "A floor ratcheting up at low traffic = leaked connections/permits."
        )
        .withUnit("{connection}")
        .createWithCallback(m => IO.delay(inflight.get()).flatMap(v => m.record(v, nameAttr)))
    yield Client[IO] { req =>
      client.run(req).flatMap { resp =>
        Resource
          .make(IO.delay(inflight.incrementAndGet()).void)(_ => IO.delay(inflight.decrementAndGet()).void)
          .map(_ => resp)
      }
    }
  }
}

object LobsterWsClient {

  private def insecureSslContext: javax.net.ssl.SSLContext =
    val trustAll = new javax.net.ssl.X509TrustManager {
      def checkClientTrusted(chain: Array[java.security.cert.X509Certificate], authType: String): Unit = ()
      def checkServerTrusted(chain: Array[java.security.cert.X509Certificate], authType: String): Unit = ()
      def getAcceptedIssuers: Array[java.security.cert.X509Certificate]                                = Array.empty
    }
    val ctx = javax.net.ssl.SSLContext.getInstance("TLS")
    ctx.init(null, Array[javax.net.ssl.TrustManager](trustAll), new java.security.SecureRandom)
    ctx

  def of(
      ignoreInvalidCert: Boolean = false,
      idleTimeout: FiniteDuration = 1.hour
  ): Resource[IO, WSClient[IO]] =
    val builder =
      val base = NettyWSClientBuilder[IO].withNioTransport.withIdleTimeout(idleTimeout)
      if ignoreInvalidCert then base.withSSLContext(insecureSslContext) else base

    val warnIfInsecure =
      IO.whenA(ignoreInvalidCert)(
        warn("[!] WS TLS certificate validation is DISABLED (ignoreInvalidCert) — dev/test only")
      )

    for
      _     <- Resource.eval(warnIfInsecure)
      raw   <- builder.resource
      mutex <- Resource.eval(cats.effect.std.Mutex[IO])
    yield withSequentialConnect(raw, mutex)

  private def withSequentialConnect(raw: WSClient[IO], mutex: cats.effect.std.Mutex[IO]): WSClient[IO] =
    WSClient[IO](respondToPings = false) { req =>
      Resource
        .make(mutex.lock.surround(raw.connect(req).allocated)) { case (conn, release) =>
          conn.send(WSFrame.Close(1000, "")).attempt.void >> release
        }
        .map(_._1)
    }
}
