package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import org.http4s.BasicCredentials
import org.http4s.Request
import org.http4s.Uri
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.headers.Authorization

object LobsterClient {
  def of: Resource[IO, Client[IO]] =
    EmberClientBuilder.default[IO].build

  def authed(client: Client[IO], credentials: BasicCredentials): Client[IO] =
    Client[IO](req => client.run(req.putHeaders(Authorization(credentials))))

  def redirect(client: Client[IO], uri: Uri): Client[IO] =

    def rewriteUri(request: Request[IO]): Request[IO] =
      request.withUri(uri.withPath(uri.path.concat(request.uri.path)))

    Client[IO](req => client.run(rewriteUri(req)))
}
