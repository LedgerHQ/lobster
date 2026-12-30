// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import java.net.URLDecoder
import java.nio.charset.StandardCharsets.UTF_8
import org.postgresql.ds.PGSimpleDataSource
import scala.util.Try

/**
 * Keep credentials out of the URL that the JDBC driver can include in diagnostics.
 */
final class PostgresUri private (
    private[lobster] val jdbcUrl: String,
    private[lobster] val user: Option[String],
    private[lobster] val password: Option[String],
    sslPassword: Option[String]
):
  override def toString: String = "PostgresUri(***)"

  private[lobster] def dataSource: PGSimpleDataSource =
    val source = PGSimpleDataSource()
    source.setURL(jdbcUrl)
    user.foreach(source.setUser)
    password.foreach(source.setPassword)
    sslPassword.foreach(source.setSslPassword)
    source

object PostgresUri:
  private val format = """postgres(?:ql)?://(?:([^:@/?#]*)(?::([^@/?#]*))?@)?([^@/?#]+)/([^/?#]+)(?:\?([^#]*))?""".r
  private val credentials = Set("user", "password", "sslpassword")

  // In URI userinfo a plus sign is literal. JDBC query parameters use form encoding.
  private def decode(text: String): String = URLDecoder.decode(text.replace("+", "%2B"), UTF_8)

  def parse(uri: String): Either[String, PostgresUri] =
    val parsed = uri match
      case format(user, password, hosts, database, query) =>
        Try {
          val params            = Option(query).toList.flatMap(_.split('&')).filter(_.nonEmpty)
          val (secret, options) = params.partition(p => credentials.contains(decode(p.takeWhile(_ != '='))))
          val values            = secret.map { p =>
            val (key, value) = p.span(_ != '=')
            decode(key) -> URLDecoder.decode(value.drop(1), UTF_8)
          }.toMap
          val suffix = if options.isEmpty then "" else options.mkString("?", "&", "")
          val result = new PostgresUri(
            s"jdbc:postgresql://$hosts/$database$suffix",
            Option(user).filter(_.nonEmpty).map(decode).orElse(values.get("user")),
            Option(password).map(decode).orElse(values.get("password")),
            values.get("sslpassword")
          )
          val _ = result.dataSource // Validate the host list and ports before the pool starts.
          result
        }.toOption
      case _ => None
    parsed.toRight("Invalid connectionUri: expected postgresql://user@host:port/database")
