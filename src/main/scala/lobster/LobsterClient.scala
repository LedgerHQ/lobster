package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import fs2.io.net.tls.TLSContext
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder

object LobsterClient {
  def of(
      maxTotalConnections: Int = 400,
      maxConnectionsPerHost: Int = 400,
      ignoreInvalidCert: Boolean = false
  ): Resource[IO, Client[IO]] = {
    val builder = EmberClientBuilder
      .default[IO]
      .withMaxTotal(maxTotalConnections)
      .withMaxPerKey(_ => maxConnectionsPerHost)

    if ignoreInvalidCert then
      TLSContext.Builder.forAsync[IO].insecureResource.flatMap { tlsContext =>
        builder.withTLSContext(tlsContext).build
      }
    else builder.build
  }

}
