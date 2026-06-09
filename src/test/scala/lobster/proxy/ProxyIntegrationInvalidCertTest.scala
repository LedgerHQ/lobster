// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.proxy

import cats.effect.IO
import cats.effect.ResourceIO
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import fs2.io.net.tls.TLSContext
import io.circe.Json
import io.circe.syntax.*
import java.io.FileInputStream
import java.security.KeyStore
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import lobster.*
import lobster.Fixtures
import lobster.circe.given
import lobster.desc.*
import lobster.remotes.Http4sRemoteTest
import munit.CatsEffectSuite
import org.http4s.Method
import org.http4s.Request
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.implicits.*
import org.http4s.server.Router
import org.http4s.server.Server

class ProxyIntegrationInvalidCertTest extends CatsEffectSuite {
  private val portNumber: AtomicInteger = AtomicInteger(11_100)

  private def httpsServer(portNumber: Port): ResourceIO[Server] =
    val ks           = KeyStore.getInstance("JKS")
    val keystorePath = "src/test/resources/invalid-keystore.jks"
    val password     = "changeit".toCharArray
    ks.load(new FileInputStream(keystorePath), password)
    val kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    kmf.init(ks, password)
    val sslContext = SSLContext.getInstance("TLS")
    sslContext.init(kmf.getKeyManagers, null, null)
    val tlsContext = TLSContext.Builder.forAsync[IO].fromSSLContext(sslContext)
    for {

      server <- EmberServerBuilder
        .default[IO]
        .withHost(host"localhost")
        .withPort(portNumber)
        .withHttpApp(Router("/" -> Http4sRemoteTest.okJrpc).orNotFound)
        .withTLS(tlsContext)
        .build
    } yield server
  private def clientR: ResourceIO[Client[IO]] = EmberClientBuilder.default[IO].build

  private def runProxyTest(remote: TopologyDesc, lobsterPort: Port): IO[Json] = {
    for {
      _ <- Lobster
        .of(
          LobsterDesc(
            remote = remote,
            port = lobsterPort,
            adminPort = Port.fromInt(portNumber.getAndIncrement()).get,
            telemetry = Telemetry.Enabled.No
          )
        )
        .background
      client <- clientR
      req = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
        .withEntity(RequestBody.single(Fixtures.someJrpcRequest))
      resp <- client.run(req)
    } yield resp
  }.use(_.as[Json])

  private def topology(uri: String, ignoreInvalidCert: Boolean): TopologyDesc =
    TopologyDesc(
      backends = Map(
        "node" -> RemoteDesc.HttpEndpoint(
          "test",
          uri,
          healthDesc = HealthCheckDesc.AlwaysEnabled,
          version = Version.V2,
          ignoreInvalidCert = ignoreInvalidCert
        )
      ),
      frontends = Map("/" -> FrontendDesc(org.http4s.Uri.Path.Root, RemoteDesc.Ref("node")))
    )

  test("proxy fails to connect to server with invalid certificate") {
    for {
      server <- httpsServer(Port.fromInt(portNumber.getAndIncrement()).get)
      lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
      remote      = topology(
        s"https://${server.address.getHostString}:${server.address.getPort}/",
        ignoreInvalidCert = false
      )
      wireResponse <- runProxyTest(remote, lobsterPort).toResource
    } yield {
      assert(wireResponse.hcursor.downField("error").succeeded)
      assertEquals(
        wireResponse.hcursor.downField("error").get[String]("message"),
        Right("Lobster upstream call failed")
      )
      assertEquals(wireResponse.hcursor.downField("error").get[Int]("code"), Right(-32603))
      assertEquals(
        wireResponse.hcursor.downField("error").get[Json]("data"),
        Right(
          "javax.net.ssl.SSLHandshakeException: (certificate_unknown) PKIX path building failed: sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target".asJson
        )
      )
    }
  }

  test("proxy should success to connect to server with invalid certificate when ignoreInvalidCert is true") {
    for {
      server <- httpsServer(Port.fromInt(portNumber.getAndIncrement()).get)
      lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
      remote      = topology(
        s"https://${server.address.getHostString}:${server.address.getPort}/",
        ignoreInvalidCert = true
      )
      wireResponse <- runProxyTest(remote, lobsterPort).toResource
    } yield {
      assert(!wireResponse.hcursor.downField("error").succeeded)
      assertEquals(wireResponse.hcursor.get[Int]("result"), Right(42))
    }
  }
}
