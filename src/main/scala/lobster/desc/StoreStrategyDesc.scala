// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import java.net.URLDecoder
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Properties
import org.postgresql.Driver
import org.postgresql.PGProperty
import org.postgresql.ds.PGSimpleDataSource
import scala.concurrent.duration.FiniteDuration
import scala.util.Try

sealed trait StoreStrategyDesc

object StoreStrategyDesc:
  case class Memory(maxBytes: Long) extends StoreStrategyDesc

  case class Postgresql(
      connectionUri: PostgresUri,
      network: String,
      table: String,
      maxConns: Int,
      readTimeout: FiniteDuration,
      writeTimeout: FiniteDuration
  ) extends StoreStrategyDesc

/**
 * Keep the parsed properties private. Each pool needs its own mutable data source.
 */
final class PostgresUri private (properties: Properties):
  override def toString: String = "PostgresUri(***)"

  private[lobster] def dataSource: PGSimpleDataSource =
    val source = PGSimpleDataSource()
    PGProperty.values().foreach(p => source.setProperty(p, p.getOrNull(properties)))
    source

object PostgresUri:
  // JDBC accepts a host list and query options, but not user:password@ before the hosts.
  private val format = """postgres(?:ql)?://(?:([^:@/?#]*)(?::([^@/?#]*))?@)?([^@/?#]+/[^/?#]+(?:\?[^#]*)?)""".r

  private def decode(text: String): String = URLDecoder.decode(text.replace("+", "%2B"), UTF_8)

  def parse(uri: String): Either[String, PostgresUri] =
    val parsed = uri match
      case format(user, password, address) =>
        Try {
          val props = Driver.parseURL(s"jdbc:postgresql://$address", null)
          Option(props).map { p =>
            Option(user).filter(_.nonEmpty).foreach(u => PGProperty.USER.set(p, decode(u)))
            Option(password).foreach(pw => PGProperty.PASSWORD.set(p, decode(pw)))
            new PostgresUri(p)
          }
        }.toOption.flatten
      case _ => None
    parsed.toRight("Invalid connectionUri: expected postgresql://user@host:port/database")
