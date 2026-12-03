// SPDX-FileCopyrightText: 2024 Ledger SAS
// SPDX-License-Identifier: Apache-2.0

package lobster.scanner

final class JsonScanException(message: String) extends RuntimeException(message)

/**
 * High-level scan position exposed to stream callers (`AwaitTopLevel` means between root objects).
 */
private[lobster] enum ScanState:
  case AwaitTopLevel
  case InObject

/**
 * Offset in a chunk of bytes.
 */
private[lobster] opaque type BytesOffset = Long
private[lobster] object BytesOffset:
  inline def zero: BytesOffset           = 0L
  inline def apply(n: Long): BytesOffset = n
  extension (s: BytesOffset)
    inline def toInt: Int                         = s.toInt
    inline def +(other: BytesOffset): BytesOffset = s + other
    inline def until(end: BytesOffset): Int       = (end - s).toInt
