// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.util.Try

opaque type ByteSize = Long

object ByteSize:

  def apply(bytes: Long): ByteSize = bytes

  extension (size: ByteSize) def bytes: Long = size

  private val format = raw"(\d+)\s*(B|KB|MB|GB)?".r

  /**
   * Parses sizes such as `512`, `100KB` or `256MB`. Units are powers of 1024 and ignore case.
   */
  def parse(input: String): Either[String, ByteSize] =
    val parsed = input.trim.toUpperCase match
      case format(digits, unit) =>
        val factor = unit match
          case "KB" => 1L << 10
          case "MB" => 1L << 20
          case "GB" => 1L << 30
          case _    => 1L
        Try(Math.multiplyExact(digits.toLong, factor)).toOption
      case _ => None
    parsed.toRight(s"Invalid size '$input': expected a number and an optional unit (B, KB, MB, GB)")
