// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.util.Try

/**
 * A regex that matches the whole text, as in `MethodFilter`.
 */
final case class RegexPattern(regex: String):
  private val compiled = regex.r

  def matches(text: String): Boolean = compiled.matches(text)

object RegexPattern:
  val Any: RegexPattern = RegexPattern(".*")

  def parse(regex: String): Either[String, RegexPattern] =
    Try(RegexPattern(regex)).toOption.toRight(s"Invalid regex: $regex")
