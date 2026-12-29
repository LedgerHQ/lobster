// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

/**
 * How an endpoint sends its `authToken` in the `Authorization` header.
 *
 *   - `Basic`: `authToken` is the base64 of `user:password`, sent as `Basic <authToken>`.
 *   - `Bearer`: `authToken` is an opaque token, sent as `Bearer <authToken>`.
 */
enum AuthSchemeDesc:
  case Basic, Bearer
