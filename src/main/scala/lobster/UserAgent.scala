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
 * Normalized client name of a `User-Agent`. Only built by `UserAgent.client`, or from the config
 * by `UserAgent.Matcher`, so its values stay bounded and are safe to use as a metric attribute.
 */
opaque type UserAgent = String

object UserAgent:
  val Unknown: UserAgent = "unknown"
  val Other: UserAgent   = "other"
  val Browser: UserAgent = "browser"

  /**
   * Matched as case-insensitive substrings, first match wins: specific names come before generic ones.
   */
  private val known: List[(String, UserAgent)] = List(
    "ledgerwallet"      -> "ledgerwallet",
    "ledgerlive"        -> "ledgerlive",
    "a4/"               -> "a4",
    "reactnative"       -> "reactnative",
    "okhttp"            -> "okhttp",
    "cfnetwork"         -> "cfnetwork",
    "axios"             -> "axios",
    "node-fetch"        -> "node-fetch",
    "undici"            -> "undici",
    "curl"              -> "curl",
    "wget"              -> "wget",
    "python-requests"   -> "python-requests",
    "python-httpx"      -> "python-httpx",
    "aiohttp"           -> "aiohttp",
    "python-urllib"     -> "python-urllib",
    "go-http-client"    -> "go-http-client",
    "java-http-client"  -> "java-http-client",
    "apache-httpclient" -> "apache-httpclient",
    "akka-http"         -> "akka-http",
    "pekko-http"        -> "pekko-http",
    "http4s-ember"      -> "http4s-ember",
    "postmanruntime"    -> "postmanruntime",
    "dart"              -> "dart",
    "node"              -> "node",
    "java"              -> "java",
    "mozilla"           -> Browser
  )

  def client(raw: Option[String]): UserAgent = Matcher.default.client(raw)

  def raw(headers: Headers): Option[String] = headers.get(ci"User-Agent").map(_.head.value)

  def fromHeaders(headers: Headers): UserAgent = client(raw(headers))

  /**
   * The built-in list, after the clients that the config adds (`userAgents`). A config pattern
   * is a regex searched in the raw value: anchor it with `^`, and use `(?i)` to ignore case.
   */
  final class Matcher private (extra: List[(Regex, UserAgent)]):

    def client(raw: Option[String]): UserAgent =
      raw.map(_.trim).filter(_.nonEmpty) match
        case None     => Unknown
        case Some(ua) =>
          val lower = ua.toLowerCase
          extra
            .collectFirst { case (pattern, name) if pattern.findFirstIn(ua).isDefined => name }
            .orElse(known.collectFirst { case (needle, name) if lower.contains(needle) => name })
            .getOrElse(Other)

    def fromHeaders(headers: Headers): UserAgent = client(raw(headers))

  object Matcher:
    val default: Matcher = Matcher(Nil)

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
