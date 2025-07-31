package lobster

import cats.effect.IO
import org.http4s.*
import org.http4s.client.Client

case class DefaultRedirect(
    uri: Uri,
    auth: Option[BasicCredentials]
)

object DefaultRedirect {
  def httpApp(client: Client[IO], defaultRedirect: DefaultRedirect): HttpApp[IO] =
    val inner = defaultRedirect.auth match {
      case Some(token) => LobsterClient.redirect(LobsterClient.authed(client, token), defaultRedirect.uri)
      case None        => LobsterClient.redirect(client, defaultRedirect.uri)
    }

    inner.toHttpApp
}
