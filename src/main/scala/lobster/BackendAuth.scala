// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import org.http4s.Credentials
import org.http4s.headers.Authorization

/**
 * The `Authorization` header that an endpoint sends to its backend, built from its `authToken`.
 *
 *   - `""`: no header.
 *   - `<scheme> <credentials>` (for example `Bearer abc` or `Basic dXNlcjpwYXNz`): sent as-is.
 *
 * Any other value is an error: Lobster never sends a backend request without the header it was told to send.
 */
object BackendAuth:

  def header(authToken: String): Either[String, Option[Authorization]] =
    if authToken.isEmpty then Right(None)
    else if authToken.exists(_.isControl) then Left("authToken must not contain control characters")
    else
      Authorization
        .parse(authToken)
        .toOption
        .filter(hasCredentials)
        .toRight("authToken must be '<scheme> <credentials>', for example 'Bearer <token>' or 'Basic <base64>'")
        .map(Some(_))

  // `AuthParams` holds a non-empty list by construction.
  private def hasCredentials(header: Authorization): Boolean = header.credentials match
    case Credentials.Token(_, token) => token.nonEmpty
    case _: Credentials.AuthParams   => true
