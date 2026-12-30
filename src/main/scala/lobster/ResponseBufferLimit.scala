// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

/**
 * Maximum bytes retained for one JSON-RPC object. Cache entries must fit in a byte array.
 */
opaque type ResponseBufferLimit = Long

object ResponseBufferLimit:
  val default: ResponseBufferLimit = 64L * 1024 * 1024

  def fromBytes(bytes: Long): Either[String, ResponseBufferLimit] =
    Either.cond(
      bytes > 0 && bytes <= Int.MaxValue,
      bytes,
      s"maxResponseBufferBytes must be between 1 and ${Int.MaxValue}, got $bytes"
    )

  extension (limit: ResponseBufferLimit) def bytes: Long = limit
