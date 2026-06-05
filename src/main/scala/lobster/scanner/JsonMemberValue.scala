// SPDX-FileCopyrightText: 2024 Ledger SAS
// SPDX-License-Identifier: Apache-2.0

package lobster.scanner

import tools.jackson.core.JsonParser

/**
 * Restricted JSON parser to read at the current position.
 */
opaque type JsonTokenReader = JsonParser
object JsonTokenReader:
  inline def apply(parser: JsonParser): JsonTokenReader = parser

  extension (v: JsonTokenReader)
    inline def readInt: Int               = v.getIntValue()
    inline def readString: String         = v.getString()
    inline def readLong: Long             = v.getLongValue()
    inline def readBoolean: Boolean       = v.getBooleanValue()
    inline def readDouble: Double         = v.getDoubleValue()
    inline def readFloat: Float           = v.getFloatValue()
    inline def readBigDecimal: BigDecimal = v.getDecimalValue()
    inline def readBigInteger: BigInt     = v.getBigIntegerValue()
    inline def readBytes: Array[Byte]     = v.getBinaryValue()
