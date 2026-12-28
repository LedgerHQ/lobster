// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import java.net.URLDecoder
import java.nio.charset.StandardCharsets.UTF_8
import org.postgresql.ds.PGSimpleDataSource
import scala.util.Try

/**
 * A `postgresql://user:password@host:port/database?sslmode=require` URI, split for JDBC, which does not accept
 * credentials before the host. The text form hides everything because the URI can hold a password.
 */
final case class PostgresUri(jdbcUrl: String, user: Option[String], password: Option[String]):
  override def toString: String = "PostgresUri(***)"

object PostgresUri:

  private val format = raw"postgres(?:ql)?://(?:([^:@/?]*)(?::([^@/?]*))?@)?([^@/?]+)/([^/?]+)(\?.*)?".r

  def parse(uri: String): Either[String, PostgresUri] =
    val parsed = uri match
      case format(user, password, hosts, database, query) =>
        val (passwords, parameters) =
          Option(query).toList.flatMap(_.drop(1).split('&')).partition(_.startsWith("password="))
        val jdbcUrl = s"jdbc:postgresql://$hosts/$database${parameters.mkString("?", "&", "")}".stripSuffix("?")
        Try {
          PGSimpleDataSource().setURL(jdbcUrl) // fails on a URL that the driver refuses, such as a bad port
          PostgresUri(
            jdbcUrl,
            Option(user).filter(_.nonEmpty).map(decode),
            (Option(password) ++ passwords.map(_.stripPrefix("password="))).find(_.nonEmpty).map(decode)
          )
        }.toOption
      case _ => None
    // The error must not repeat the URI: it can hold a password.
    parsed.toRight("Invalid connectionUri: expected postgresql://user@host:port/database")

  // URLDecoder is for forms, where `+` is a space. In a URI, `+` is just `+`.
  private def decode(text: String): String = URLDecoder.decode(text.replace("+", "%2B"), UTF_8)
