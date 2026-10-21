// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import io.circe.JsonObject
import io.circe.syntax.*
import org.http4s.Header
import org.http4s.Headers
import org.typelevel.ci.*

/**
 * Cross-service tracing id carried by the `X-Correlation-ID` header (Ledger convention).
 */
opaque type CorrelationId = String

object CorrelationId:
  val headerName: CIString = ci"X-Correlation-ID"

  private val maxLength = 128

  /**
   * Accepts any non-blank, printable ASCII value without whitespace, up to 128 characters.
   */
  def parse(raw: String): Option[CorrelationId] =
    val value = raw.trim
    Option.when(value.nonEmpty && value.length <= maxLength && value.forall(c => c > ' ' && c < '\u007f'))(value)

  def random: IO[CorrelationId] = IO.randomUUID.map(_.toString)

  /**
   * Reads the incoming header, or generates a new id when it is absent or invalid.
   */
  def fromHeaders(headers: Headers): IO[CorrelationId] =
    headers.get(headerName).flatMap(values => parse(values.head.value)).fold(random)(IO.pure)

  extension (id: CorrelationId)
    def value: String      = id
    def header: Header.Raw = Header.Raw(headerName, id)
    def toHeaders: Headers = Headers(header)

/**
 * Maps a raw `User-Agent` to a bounded set of client names, safe to use as a metric attribute.
 */
object UserAgent:
  val Unknown = "unknown"
  val Other   = "other"
  val Browser = "browser"

  /**
   * Matched as case-insensitive substrings, first match wins: specific names come before generic ones.
   */
  private val known: List[(String, String)] = List(
    "ledgerwallet"      -> "ledgerwallet",
    "ledgerlive"        -> "ledgerlive",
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

  def client(raw: Option[String]): String =
    raw.map(_.trim.toLowerCase).filter(_.nonEmpty) match
      case None     => Unknown
      case Some(ua) => known.collectFirst { case (needle, name) if ua.contains(needle) => name }.getOrElse(Other)

/**
 * Identity of the caller of a frontend request, read from the incoming HTTP headers.
 */
final case class Caller(correlationId: Option[CorrelationId], userAgent: Option[String]):
  val client: String = UserAgent.client(userAgent)

  def correlationHeaders: Headers = correlationId.fold(Headers.empty)(_.toHeaders)

  /**
   * Flat fields merged into JSON log records (Datadog facets).
   */
  val logFields: JsonObject = JsonObject(
    "ledger.correlation_id" -> correlationId.map(_.value).asJson,
    "http.useragent"        -> userAgent.asJson,
    "user_agent.name"       -> client.asJson
  )

object Caller:
  val empty: Caller = Caller(None, None)

  def fromHeaders(headers: Headers): IO[Caller] =
    CorrelationId
      .fromHeaders(headers)
      .map(id => Caller(Some(id), headers.get(ci"User-Agent").map(_.head.value)))
