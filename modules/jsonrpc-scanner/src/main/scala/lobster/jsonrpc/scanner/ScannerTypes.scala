package lobster.jsonrpc.scanner

final class JsonScanException(message: String) extends RuntimeException(message)

/**
 * Two-state machine: [[AwaitTopLevel]] before a root object is entered, [[InRootObject]] while inside one.
 */
private type ScanState = Int
private inline val AwaitTopLevel = 0
private inline val InRootObject  = 1

/**
 * Nesting depth of JSON structures needing to be skipped.
 * Zero means no need to skip.
 */
private opaque type DepthToSkip = Int
private object DepthToSkip:
  inline def zero: DepthToSkip          = 0
  inline def apply(n: Int): DepthToSkip = n
  extension (d: DepthToSkip)
    inline def isSkipping: Boolean = d > 0
    inline def inc: DepthToSkip    = d + 1
    inline def dec: DepthToSkip    = d - 1

/**
 * The most-recently-seen field name inside a root object.
 */
private opaque type PreviousKey = Option[String]
private object PreviousKey:
  inline def absent: PreviousKey          = scala.None
  inline def of(key: String): PreviousKey = scala.Some(key)
  extension (k: PreviousKey)
    inline def isDefined: Boolean = k.isDefined
    inline def get: String        = k.get

/**
 * Offset in a chunk of bytes.
 */
private opaque type BytesOffset = Long
private object BytesOffset:
  inline def zero: BytesOffset           = 0L
  inline def apply(n: Long): BytesOffset = n
  extension (s: BytesOffset)
    inline def toInt: Int                         = s.toInt
    inline def +(other: BytesOffset): BytesOffset = s + other
    inline def until(end: BytesOffset): Int       = (end - s).toInt
