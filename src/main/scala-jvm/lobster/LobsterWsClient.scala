// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import java.net.Socket
import java.net.http.HttpClient
import java.security.SecureRandom
import java.security.cert.X509Certificate
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLEngine
import javax.net.ssl.TrustManager
import javax.net.ssl.X509ExtendedTrustManager
import org.http4s.client.websocket.WSClient
import org.http4s.jdkhttpclient.JdkWSClient
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration
import scribe.cats.io.*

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
