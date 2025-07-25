package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import fs2.io.net.tls.TLSContext
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder

object LobsterClient {
  def of(ignoreInvalidCert: Boolean = false): Resource[IO, Client[IO]] = {
    for
      tlsContext <- TLSContext.Builder.forAsync[IO].insecureResource
      builder = if ignoreInvalidCert then
        EmberClientBuilder.default[IO].withTLSContext(tlsContext)
      else
        EmberClientBuilder.default[IO]
      client <- builder.build
    yield client
  }
}
