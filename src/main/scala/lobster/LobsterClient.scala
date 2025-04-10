package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder

object LobsterClient {
  def of: Resource[IO, Client[IO]] =
    EmberClientBuilder.default[IO].build
}
