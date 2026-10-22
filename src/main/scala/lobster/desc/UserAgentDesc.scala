// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

/**
 * A client name for the `user_agent.name` attribute: `pattern` is a regex searched in the raw `User-Agent`.
 */
final case class UserAgentDesc(name: String, pattern: String)
