// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import io.circe.JsonObject
import io.circe.syntax.*
import lobster.desc.UserAgentDesc
import org.http4s.Headers
import org.typelevel.ci.*
import org.typelevel.otel4s.Attribute
import scala.util.matching.Regex

/**
 * Normalized client name of a `User-Agent`. Only built by `UserAgent.Matcher` from the config, so
 * its values stay bounded and are safe to use as a metric attribute.
 */
opaque type UserAgent = String

object UserAgent:
  val Unknown: UserAgent = "unknown"
  val Other: UserAgent   = "other"

  def raw(headers: Headers): Option[String] = headers.get(ci"User-Agent").map(_.head.value)

  /**
   * The clients of the config (`userAgents`), tested in order: the first match wins. A pattern is a
   * regex searched in the raw value: anchor it with `^`, and use `(?i)` to ignore case.
   */
  final class Matcher private (clients: List[(Regex, UserAgent)]):

    def client(raw: Option[String]): UserAgent =
      raw.map(_.trim).filter(_.nonEmpty) match
        case None     => Unknown
        case Some(ua) =>
          clients.collectFirst { case (pattern, name) if pattern.findFirstIn(ua).isDefined => name }.getOrElse(Other)

    def fromHeaders(headers: Headers): UserAgent = client(raw(headers))

  object Matcher:
    val empty: Matcher = Matcher(Nil)

    // The names come from the config, never from a request, so the attribute stays bounded.
    def apply(clients: List[UserAgentDesc]): Matcher =
      new Matcher(clients.map(c => c.pattern.r -> (c.name: UserAgent)))

  extension (userAgent: UserAgent)
    def value: String = userAgent

    def attribute: Attribute[String] = Attribute("user_agent.name", userAgent)

    /**
     * Flat field merged into JSON log records (Datadog facet), same name as the metric attribute.
     */
    def logFields: JsonObject = JsonObject("user_agent.name" -> userAgent.asJson)
