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

  private val known: Set[String] = Set(
    "ledgerwallet",
    "ledgerlive",
    "reactnative",
    "okhttp",
    "cfnetwork",
    "dart",
    "node",
    "undici",
    "axios",
    "node-fetch",
    "got",
    "curl",
    "wget",
    "python-requests",
    "python-httpx",
    "python-urllib",
    "aiohttp",
    "go-http-client",
    "java",
    "java-http-client",
    "apache-httpclient",
    "akka-http",
    "pekko-http",
    "http4s-ember",
    "postmanruntime"
  )

  /**
   * The leading product token, lower-cased: `LedgerWallet/4.22.0 (...)` gives `ledgerwallet`.
   */
  def product(raw: String): String =
    raw.trim.takeWhile(c => c != '/' && c != ' ' && c != ';' && c != '(').toLowerCase

  def client(raw: Option[String]): String =
    raw.map(product).filter(_.nonEmpty) match
      case None                      => Unknown
      case Some("mozilla")           => Browser
      case Some(name) if known(name) => name
      case Some(_)                   => Other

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
