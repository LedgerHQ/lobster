package lobster.proxy

import cats.effect.IO
import cats.effect.ResourceIO
import com.comcast.ip4s.Port
import com.comcast.ip4s.host
import fs2.io.net.tls.TLSContext
import io.circe.syntax.*

import java.util.concurrent.atomic.AtomicInteger
import lobster.Fixtures
import lobster.HealthCheckDesc
import lobster.Lobster
import lobster.RemoteDesc
import lobster.RequestBody
import lobster.Telemetry
import lobster.Version
import lobster.WireResponse
import lobster.circe.given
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

import java.io.FileInputStream
import java.security.KeyStore
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext

class ProxyIntegrationInvalidCertTest extends CatsEffectSuite {
  private val portNumber: AtomicInteger = AtomicInteger(11_100)

  private def httpsServer(portNumber: Port): ResourceIO[Server] =
    val ks = KeyStore.getInstance("JKS")
    val keystorePath = "src/test/resources/invalid-keystore.jks"
    val password = "changeit".toCharArray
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

  test("proxy fails to connect to server with invalid certificate") {
    {
      for
        server <- httpsServer(Port.fromInt(portNumber.getAndIncrement()).get)
        url         = s"https://${server.address.getHostString}:${server.address.getPort}/"
        lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
        adminPort   = Port.fromInt(portNumber.getAndIncrement()).get
        remote = RemoteDesc.Endpoint(
          "test",
          url,
          None,
          None,
          HealthCheckDesc.AlwaysEnabled,
          Version.V2
        )

        _ <- Lobster
          .of(remote, port = lobsterPort, adminPort = adminPort, telemetryEnabled = Telemetry.Enabled.No)
          .background
        client <- clientR
        req = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
          .withEntity(RequestBody.single(Fixtures.someJrpcRequest))
        resp <- client.run(req)
      yield resp
    }.use {
      _.attemptAs[WireResponse]
        .map { wireResponse =>
          assert(wireResponse.error.isDefined)
          assertEquals(wireResponse.error.get.message, "Internal error")
          assertEquals(wireResponse.error.get.code, -32603)
          assertEquals(wireResponse.error.get.data, Some("javax.net.ssl.SSLHandshakeException: (certificate_unknown) PKIX path building failed: sun.security.provider.certpath.SunCertPathBuilderException: unable to find valid certification path to requested target".asJson))
        }
        .leftMap(e => fail(e.toString))
        .value
    }
  }

  test("proxy should success to connect to server with invalid certificate") {
    {
      for
        server <- httpsServer(Port.fromInt(portNumber.getAndIncrement()).get)
        lobsterPort = Port.fromInt(portNumber.getAndIncrement()).get
        remote = RemoteDesc.Endpoint(
          "test",
          s"https://${server.address.getHostString}:${server.address.getPort}/",
          None,
          None,
          HealthCheckDesc.AlwaysEnabled,
          Version.V2,
          ignoreInvalidCert = true
        )

        _ <- Lobster
          .of(
            remote,
            port = lobsterPort,
            adminPort = Port.fromInt(portNumber.getAndIncrement()).get,
            telemetryEnabled = Telemetry.Enabled.No
          )
          .background
        client <- clientR
        req = Request[IO](uri = Uri.unsafeFromString(s"http://localhost:$lobsterPort"), method = Method.POST)
          .withEntity(RequestBody.single(Fixtures.someJrpcRequest))
        _    <- scribe.cats.io.info(s"req: $req").toResource
        resp <- client.run(req)
      yield resp
    }.use {
      _.attemptAs[WireResponse]
        .map { wireResponse =>
          assert(wireResponse.error.isEmpty)
          println(wireResponse)
          assert(wireResponse.result.contains(42.asJson))
        }
        .leftMap(e => fail(e.toString))
        .value
    }
  }
}
