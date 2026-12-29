// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import org.http4s.BasicCredentials
import org.http4s.Credentials
import org.http4s.headers.Authorization

/**
 * The `Authorization` header that an endpoint sends to its backend, built from its `authToken`.
 *
 *   - `""`: no header.
 *   - `<scheme> <credentials>` (for example `Bearer abc` or `Basic dXNlcjpwYXNz`): sent as-is.
 *   - one word without a space: legacy format, the base64 of `user:password`, sent as `Basic <authToken>`.
 */
object BackendAuth:

  // @why: base64 never contains a space, so a space always means `<scheme> <credentials>`;
  // the legacy format keeps working without a migration of the deployed configurations.
  def header(authToken: String): Either[String, Option[Authorization]] =
    if authToken.isEmpty then Right(None)
    else if authToken.exists(_.isControl) then Left("authToken must not contain control characters")
    else if authToken.contains(' ') then withScheme(authToken).map(Some(_))
    else Right(BasicCredentials.fromString(authToken).map(Authorization(_)))

  private def withScheme(authToken: String): Either[String, Authorization] =
    Authorization
      .parse(authToken)
      .left
      .map(_ => s"authToken must be '<scheme> <credentials>', for example 'Bearer <token>'")
      .filterOrElse(hasCredentials, "authToken has a scheme but no credentials")

  // `AuthParams` holds a non-empty list by construction.
  private def hasCredentials(header: Authorization): Boolean = header.credentials match
    case Credentials.Token(_, token) => token.nonEmpty
    case _: Credentials.AuthParams   => true
