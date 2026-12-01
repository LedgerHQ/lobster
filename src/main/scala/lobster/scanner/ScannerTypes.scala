// SPDX-FileCopyrightText: 2024 Ledger SAS
// SPDX-License-Identifier: Apache-2.0

package lobster.scanner

import scala.annotation.switch
import tools.jackson.core.JsonToken
import tools.jackson.core.JsonTokenId.*

final class JsonScanException(message: String) extends RuntimeException(message)

/**
 * State machine for the JSON object scanner.
 */
private[lobster] sealed abstract class ScanState:
  def computeKey(token: JsonToken): Int

/**
 * State machine keys.
 */
private[lobster] object ScanState:
  inline val START_OBJECT_AWAIT_TOP_LEVEL        = 0
  inline val START_OBJECT_IN_OBJECT              = 1
  inline val START_OBJECT_IN_OBJECT_HAS_PREV_KEY = 2
  inline val START_OBJECT_IN_OBJECT_SKIPPING     = 3
  inline val END_OBJECT_IN_OBJECT                = 5
  inline val END_OBJECT_IN_OBJECT_SKIPPING       = 7
  inline val START_ARRAY_AWAIT_TOP_LEVEL         = 8
  inline val START_ARRAY_IN_OBJECT               = 9
  inline val START_ARRAY_IN_OBJECT_HAS_PREV_KEY  = 10
  inline val START_ARRAY_IN_OBJECT_SKIPPING      = 11
  inline val END_ARRAY_AWAIT_TOP_LEVEL           = 12
  inline val END_ARRAY_IN_OBJECT_SKIPPING        = 15
  inline val PROPERTY_NAME_IN_OBJECT             = 17
  inline val PROPERTY_NAME_IN_OBJECT_SKIPPING    = 19
  inline val VALUE_AWAIT_TOP_LEVEL               = 20
  inline val VALUE_IN_OBJECT_HAS_PREV_KEY        = 22
  inline val VALUE_IN_OBJECT_SKIPPING            = 23
  inline val NOT_AVAILABLE                       = 24
  inline val MALFORMED_JSON                      = 25
  inline val END_ERROR_OBJECT                    = 26
  inline val PROPERTY_NAME_IN_ERROR_OBJECT       = 27
  inline val VALUE_IN_ERROR_OBJECT               = 28
  inline val START_NESTED_IN_ERROR_OBJECT        = 29
  inline val START_NESTED_IN_ERROR_SKIPPING      = 30
  inline val END_NESTED_IN_ERROR_SKIPPING        = 31
  inline val SKIP_IN_ERROR_SKIPPING              = 32

import ScanState.*

/**
 * Waiting for the opening `{` of a root-level JSON object. stateKey = 0b000
 */
private[lobster] case object AwaitTopLevel extends ScanState:
  def computeKey(token: JsonToken): Int = (token.id(): @switch) match
    case ID_NOT_AVAILABLE | ID_NO_TOKEN => NOT_AVAILABLE
    case ID_START_OBJECT                => START_OBJECT_AWAIT_TOP_LEVEL
    case ID_END_OBJECT                  => MALFORMED_JSON
    case ID_START_ARRAY                 => START_ARRAY_AWAIT_TOP_LEVEL
    case ID_END_ARRAY                   => END_ARRAY_AWAIT_TOP_LEVEL
    case ID_PROPERTY_NAME               => MALFORMED_JSON
    case _                              => VALUE_AWAIT_TOP_LEVEL

/**
 * Inside a root object, no pending field key, not skipping. stateKey = 0b100
 */
private[lobster] case object InObject extends ScanState:
  def computeKey(token: JsonToken): Int = (token.id(): @switch) match
    case ID_NOT_AVAILABLE | ID_NO_TOKEN => NOT_AVAILABLE
    case ID_START_OBJECT                => START_OBJECT_IN_OBJECT
    case ID_END_OBJECT                  => END_OBJECT_IN_OBJECT
    case ID_START_ARRAY                 => START_ARRAY_IN_OBJECT
    case ID_END_ARRAY                   => MALFORMED_JSON
    case ID_PROPERTY_NAME               => PROPERTY_NAME_IN_OBJECT
    case _                              => MALFORMED_JSON

/**
 * Inside a root object with a buffered field name awaiting its value. stateKey = 0b101
 */
private[lobster] case object InObjectHasPrevKey extends ScanState:
  def computeKey(token: JsonToken): Int = (token.id(): @switch) match
    case ID_NOT_AVAILABLE | ID_NO_TOKEN => NOT_AVAILABLE
    case ID_START_OBJECT                => START_OBJECT_IN_OBJECT_HAS_PREV_KEY
    case ID_END_OBJECT                  => MALFORMED_JSON
    case ID_START_ARRAY                 => START_ARRAY_IN_OBJECT_HAS_PREV_KEY
    case ID_END_ARRAY                   => MALFORMED_JSON
    case ID_PROPERTY_NAME               => MALFORMED_JSON
    case _                              => VALUE_IN_OBJECT_HAS_PREV_KEY

/**
 * Inside a root object, skipping a nested structure tracked by [[DepthToSkip]]. stateKey = 0b110
 */
private[lobster] case object InObjectSkipping extends ScanState:
  def computeKey(token: JsonToken): Int = (token.id(): @switch) match
    case ID_NOT_AVAILABLE | ID_NO_TOKEN => NOT_AVAILABLE
    case ID_START_OBJECT                => START_OBJECT_IN_OBJECT_SKIPPING
    case ID_END_OBJECT                  => END_OBJECT_IN_OBJECT_SKIPPING
    case ID_START_ARRAY                 => START_ARRAY_IN_OBJECT_SKIPPING
    case ID_END_ARRAY                   => END_ARRAY_IN_OBJECT_SKIPPING
    case ID_PROPERTY_NAME               => PROPERTY_NAME_IN_OBJECT_SKIPPING
    case _                              => VALUE_IN_OBJECT_SKIPPING

/**
 * Inside the top-level `"error": { ... }` object, no pending field key.
 */
private[lobster] case object InErrorObject extends ScanState:
  def computeKey(token: JsonToken): Int = (token.id(): @switch) match
    case ID_NOT_AVAILABLE | ID_NO_TOKEN => NOT_AVAILABLE
    case ID_END_OBJECT                  => END_ERROR_OBJECT
    case ID_PROPERTY_NAME               => PROPERTY_NAME_IN_ERROR_OBJECT
    case _                              => MALFORMED_JSON

/**
 * Inside the top-level `"error": { ... }` object with a buffered field name awaiting its value.
 */
private[lobster] case object InErrorObjectHasPrevKey extends ScanState:
  def computeKey(token: JsonToken): Int = (token.id(): @switch) match
    case ID_NOT_AVAILABLE | ID_NO_TOKEN   => NOT_AVAILABLE
    case ID_START_OBJECT | ID_START_ARRAY => START_NESTED_IN_ERROR_OBJECT
    case ID_END_OBJECT | ID_END_ARRAY     => MALFORMED_JSON
    case ID_PROPERTY_NAME                 => MALFORMED_JSON
    case _                                => VALUE_IN_ERROR_OBJECT

/**
 * Inside a nested structure within `"error"` (such as `"data": { ... }`), tracked by [[DepthToSkip]].
 */
private[lobster] case object InErrorObjectSkipping extends ScanState:
  def computeKey(token: JsonToken): Int = (token.id(): @switch) match
    case ID_NOT_AVAILABLE | ID_NO_TOKEN   => NOT_AVAILABLE
    case ID_START_OBJECT | ID_START_ARRAY => START_NESTED_IN_ERROR_SKIPPING
    case ID_END_OBJECT | ID_END_ARRAY     => END_NESTED_IN_ERROR_SKIPPING
    case _                                => SKIP_IN_ERROR_SKIPPING

/**
 * Nesting depth of JSON structures needing to be skipped.
 * Zero means no need to skip.
 */
private[lobster] opaque type DepthToSkip = Int
private[lobster] object DepthToSkip:
  inline def zero: DepthToSkip          = 0
  inline def apply(n: Int): DepthToSkip = n
  extension (d: DepthToSkip)
    inline def isSkipping: Boolean = d > 0
    inline def inc: DepthToSkip    = d + 1
    inline def dec: DepthToSkip    = d - 1

/**
 * The most-recently-seen field name inside a root object.
 */
private[lobster] opaque type PreviousKey = Option[String]
private[lobster] object PreviousKey:
  inline def absent: PreviousKey          = scala.None
  inline def of(key: String): PreviousKey = scala.Some(key)
  extension (k: PreviousKey)
    inline def isDefined: Boolean = k.isDefined
    inline def get: String        = k.get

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
