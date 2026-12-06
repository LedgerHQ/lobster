// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import fs2.io.net.SocketOption
import fs2.io.net.tls.TLSContext
import java.net.Socket
import java.net.http.HttpClient
import java.security.SecureRandom
import java.security.cert.X509Certificate
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLEngine
import javax.net.ssl.TrustManager
import javax.net.ssl.X509ExtendedTrustManager
import org.http4s.client.Client
import org.http4s.client.middleware.GZip
import org.http4s.client.websocket.WSClient
import org.http4s.ember.client.EmberClient
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.jdkhttpclient.JdkWSClient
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
      inflight <- Resource.eval(IO.delay(new java.util.concurrent.atomic.LongAdder()))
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
        .createWithCallback(m => IO.delay(inflight.sum()).flatMap(v => m.record(v, nameAttr)))
    yield
      val trackInflight = Resource.make(IO.delay(inflight.increment()))(_ => IO.delay(inflight.decrement()))
      GZip()(Client[IO] { req =>
        client.run(req).flatMap(resp => trackInflight.map(_ => resp))
      })
  }
}

object LobsterWsClient:

  // Accepts any certificate and any host name. The extended trust manager stops the JDK
  // from adding its own host name check.
  private def insecureSslContext: SSLContext =
    val trustAll = new X509ExtendedTrustManager:
      def checkClientTrusted(chain: Array[X509Certificate], authType: String): Unit                    = ()
      def checkServerTrusted(chain: Array[X509Certificate], authType: String): Unit                    = ()
      def checkClientTrusted(chain: Array[X509Certificate], authType: String, socket: Socket): Unit    = ()
      def checkServerTrusted(chain: Array[X509Certificate], authType: String, socket: Socket): Unit    = ()
      def checkClientTrusted(chain: Array[X509Certificate], authType: String, engine: SSLEngine): Unit = ()
      def checkServerTrusted(chain: Array[X509Certificate], authType: String, engine: SSLEngine): Unit = ()
      def getAcceptedIssuers: Array[X509Certificate]                                                   = Array.empty
    val ctx = SSLContext.getInstance("TLS")
    ctx.init(null, Array[TrustManager](trustAll), SecureRandom())
    ctx

  def of(ignoreInvalidCert: Boolean = false, connectTimeout: FiniteDuration = 10.seconds): Resource[IO, WSClient[IO]] =
    val warnIfInsecure =
      IO.whenA(ignoreInvalidCert)(
        warn("[!] WS TLS certificate validation is DISABLED (ignoreInvalidCert) — dev/test only")
      )
    val httpClient =
      IO.executor.flatMap { executor =>
        IO.delay {
          val builder = HttpClient
            .newBuilder()
            .executor(executor)
            .connectTimeout(java.time.Duration.ofNanos(connectTimeout.toNanos))
          (if ignoreInvalidCert then builder.sslContext(insecureSslContext) else builder).build()
        }
      }

    for
      _      <- Resource.eval(warnIfInsecure)
      client <- Resource.make(httpClient)(c => IO.blocking(c.shutdownNow()))
    yield JdkWSClient[IO](client)
