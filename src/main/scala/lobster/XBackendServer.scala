package lobster

import cats.syntax.all.*
import org.http4s.Header
import org.http4s.ParseFailure
import org.http4s.Uri
import org.typelevel.ci.*

final case class XBackendServer(uri: Uri)

object XBackendServer {

  val name = ci"X-Backend-Server"

  given Header[XBackendServer, Header.Recurring] with
    val name = XBackendServer.name

    def parse(headerValue: String): Either[ParseFailure, XBackendServer] =
      Uri
        .fromString(headerValue)
        .leftMap(err => ParseFailure(name.toString, err.message))
        .map(uri => XBackendServer(uri))

    def value(a: XBackendServer): String =
      a.uri.renderString
}
