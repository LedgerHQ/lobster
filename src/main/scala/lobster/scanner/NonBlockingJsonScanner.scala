// SPDX-FileCopyrightText: 2024 Ledger SAS
// SPDX-License-Identifier: Apache-2.0

package lobster.scanner

import java.nio.charset.StandardCharsets.UTF_8
import lobster.IDContext
import lobster.RequestID
import scala.annotation.switch

/**
 * Pure-Scala, zero-allocation non-blocking byte-level JSON-RPC response scanner.
 *
 * Scans raw UTF-8 byte chunks incrementally across arbitrary chunk boundaries without building an
 * AST or copying skipped `result` / `error.data` payloads into intermediate character buffers.
 *
 * Extracts only the top-level JSON-RPC fields needed by Lobster:
 *   - `id` (integer or string) with exact `[from, to)` byte offsets relative to the root `{`
 *   - `result` presence and non-null status (signalled immediately on `{`, `[`, `"`, or scalar)
 *   - `error` presence and nested `error.code` / `error.message`
 *   - `method` presence (used by WebSocket upstream classification)
 */
object NonBlockingJsonScanner:

  private[lobster] case class Acc(
      id: Option[IDContext] = None,
      resultNonNull: Option[Boolean] = None,
      errorNonNull: Boolean = false,
      errorCode: Option[Int] = None,
      errorMessage: Option[String] = None,
      method: Boolean = false // a top-level `method`: a request or notification, not a response
  )

  private[lobster] enum CutResult:
    case Done(objectStartAt: BytesOffset, objectEndAt: BytesOffset, acc: Acc)
    case Continue(
        scanState: ScanState,
        acc: Acc,
        objectStartAt: BytesOffset = BytesOffset.zero
    )
    case TopLevelArray(at: BytesOffset)
    case Error(e: JsonScanException)

  // Internal scanner states
  private inline val S_AWAIT_TOP_LEVEL    = 0
  private inline val S_IN_OBJ_KEY         = 1
  private inline val S_READ_KEY           = 2
  private inline val S_IN_OBJ_COLON       = 3
  private inline val S_IN_OBJ_VALUE       = 4
  private inline val S_SKIP_STRING        = 5
  private inline val S_SKIP_SCALAR        = 6
  private inline val S_SKIP_NESTED        = 7
  private inline val S_SKIP_NESTED_STRING = 8
  private inline val S_READ_ID_STR        = 9
  private inline val S_READ_ID_NUM        = 10
  private inline val S_READ_NULL          = 11
  private inline val S_IN_ERR_KEY         = 12
  private inline val S_READ_ERR_KEY       = 13
  private inline val S_IN_ERR_COLON       = 14
  private inline val S_IN_ERR_VALUE       = 15
  private inline val S_READ_ERR_CODE      = 16
  private inline val S_READ_ERR_MSG       = 17

  // Key classifications
  private inline val KEY_OTHER   = 0
  private inline val KEY_ID      = 1
  private inline val KEY_RESULT  = 2
  private inline val KEY_ERROR   = 3
  private inline val KEY_METHOD  = 4
  private inline val KEY_CODE    = 5
  private inline val KEY_MESSAGE = 6

  // Null targets
  private inline val NULL_IGNORE = 0
  private inline val NULL_RESULT = 1

  private val NullBytes: Array[Byte] = Array('n'.toByte, 'u'.toByte, 'l'.toByte, 'l'.toByte)

  private def isWs(b: Byte): Boolean =
    b == ' ' || b == '\t' || b == '\n' || b == '\r'

  private def isScalarStart(b: Byte): Boolean =
    b == 't' || b == 'f' || b == 'n' || b == '-' || (b >= '0' && b <= '9')

  private def isScalarByte(b: Byte): Boolean =
    (b >= '0' && b <= '9') || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') ||
      b == '-' || b == '+' || b == '.'

  private def hexDigit(b: Byte): Int =
    if b >= '0' && b <= '9' then b - '0'
    else if b >= 'a' && b <= 'f' then b - 'a' + 10
    else if b >= 'A' && b <= 'F' then b - 'A' + 10
    else -1

  private def decodeJsonString(bytes: Array[Byte], len: Int, hasEscape: Boolean): String =
    if !hasEscape then new String(bytes, 0, len, UTF_8)
    else
      val raw = new String(bytes, 0, len, UTF_8)
      val sb  = new java.lang.StringBuilder(raw.length)
      var i   = 0
      while i < raw.length do
        val c = raw.charAt(i)
        if c == '\\' && i + 1 < raw.length then
          i += 1
          raw.charAt(i) match
            case '"'                       => sb.append('"')
            case '\\'                      => sb.append('\\')
            case '/'                       => sb.append('/')
            case 'b'                       => sb.append('\b')
            case 'f'                       => sb.append('\f')
            case 'n'                       => sb.append('\n')
            case 'r'                       => sb.append('\r')
            case 't'                       => sb.append('\t')
            case 'u' if i + 4 < raw.length =>
              val h0 = hexDigit(raw.charAt(i + 1).toByte)
              val h1 = hexDigit(raw.charAt(i + 2).toByte)
              val h2 = hexDigit(raw.charAt(i + 3).toByte)
              val h3 = hexDigit(raw.charAt(i + 4).toByte)
              if (h0 | h1 | h2 | h3) >= 0 then
                sb.append(((h0 << 12) | (h1 << 8) | (h2 << 4) | h3).toChar)
                i += 4
              else sb.append('u')
            case other => sb.append(other)
        else sb.append(c)
        i += 1
      sb.toString

  private[lobster] final class ScanSession:

    // Current chunk window
    private var buf: Array[Byte]          = Array.emptyByteArray
    private var pos: Int                  = 0
    private var end: Int                  = 0
    private var chunkOffset: Int          = 0
    private var consumedBeforeChunk: Long = 0L

    // Scanner state
    private var state: Int                    = S_AWAIT_TOP_LEVEL
    private var skipReturnState: Int          = S_IN_OBJ_KEY
    private var depth: Int                    = 0
    private var escaped: Boolean              = false
    private var keyKind: Int                  = KEY_OTHER
    private var keyStartOffset: Long          = 0L
    private var objectStartParserOffset: Long = 0L
    private var nullIdx: Int                  = 0
    private var nullTarget: Int               = NULL_IGNORE
    private var nullReturnState: Int          = S_IN_OBJ_KEY

    // Reusable small buffer for keys, string IDs, numbers, and error messages
    private var strBuf: Array[Byte]   = new Array[Byte](128)
    private var strLen: Int           = 0
    private var strOverflow: Boolean  = false
    private var strHasEscape: Boolean = false

    val initialState: CutResult.Continue = CutResult.Continue(ScanState.AwaitTopLevel, Acc())

    def feedInput(data: Array[Byte], offset: Int, endOffset: Int): Unit =
      consumedBeforeChunk += (pos - chunkOffset)
      buf = data
      pos = offset
      end = endOffset
      chunkOffset = offset

    private inline def curOffset: Long = consumedBeforeChunk + (pos - chunkOffset)

    private def resetStr(): Unit =
      strLen = 0
      strOverflow = false
      strHasEscape = false
      escaped = false

    private def appendStrByte(b: Byte, maxCap: Int): Unit =
      if strLen >= maxCap then strOverflow = true
      else
        if strLen == strBuf.length then
          val next = new Array[Byte](math.min(maxCap, strBuf.length * 2))
          System.arraycopy(strBuf, 0, next, 0, strLen)
          strBuf = next
        strBuf(strLen) = b
        strLen += 1

    private def matchRootKey(): Int =
      if strOverflow then KEY_OTHER
      else if strLen == 2 && strBuf(0) == 'i' && strBuf(1) == 'd' then KEY_ID
      else if strLen == 6 && strBuf(0) == 'r' && strBuf(1) == 'e' && strBuf(2) == 's' &&
        strBuf(3) == 'u' && strBuf(4) == 'l' && strBuf(5) == 't'
      then KEY_RESULT
      else if strLen == 5 && strBuf(0) == 'e' && strBuf(1) == 'r' && strBuf(2) == 'r' &&
        strBuf(3) == 'o' && strBuf(4) == 'r'
      then KEY_ERROR
      else if strLen == 6 && strBuf(0) == 'm' && strBuf(1) == 'e' && strBuf(2) == 't' &&
        strBuf(3) == 'h' && strBuf(4) == 'o' && strBuf(5) == 'd'
      then KEY_METHOD
      else KEY_OTHER

    private def matchErrorKey(): Int =
      if strOverflow then KEY_OTHER
      else if strLen == 4 && strBuf(0) == 'c' && strBuf(1) == 'o' && strBuf(2) == 'd' && strBuf(3) == 'e' then KEY_CODE
      else if strLen == 7 && strBuf(0) == 'm' && strBuf(1) == 'e' && strBuf(2) == 's' &&
        strBuf(3) == 's' && strBuf(4) == 'a' && strBuf(5) == 'g' && strBuf(6) == 'e'
      then KEY_MESSAGE
      else KEY_OTHER

    private def parseIntStrict(): Either[String, Int] =
      if strLen == 0 || strOverflow then Left("invalid integer")
      else
        var i   = 0
        val neg = strBuf(0) == '-'
        if neg then i = 1
        if i >= strLen then Left("invalid integer")
        else
          var v = 0L
          while i < strLen do
            val b = strBuf(i)
            if b < '0' || b > '9' then return Left("non-integer number")
            v = v * 10L + (b - '0')
            if (!neg && v > Int.MaxValue) || (neg && -v < Int.MinValue) then
              return Left(s"Numeric value (${new String(strBuf, 0, strLen, UTF_8)}) out of range of int")
            i += 1
          Right(if neg then (-v).toInt else v.toInt)

    private def parseIntOpt(): Option[Int] =
      parseIntStrict().toOption

    def computeCut(cont: CutResult.Continue): CutResult =
      val a             = buf
      val e             = end
      val callStartPos  = pos
      var acc           = cont.acc
      var objectStartAt = cont.objectStartAt

      while pos < e do
        (state: @switch) match

          case S_AWAIT_TOP_LEVEL =>
            var p = pos
            while p < e && (isWs(a(p)) || a(p) == ',') do p += 1
            pos = p
            if p < e then
              val b = a(p)
              if b == '{' then
                objectStartParserOffset = curOffset
                objectStartAt = BytesOffset(p - callStartPos)
                pos = p + 1
                state = S_IN_OBJ_KEY
              else if b == '[' || b == ']' then
                pos = p + 1
                return CutResult.TopLevelArray(BytesOffset(pos - callStartPos))
              else if b == '"' then
                pos = p + 1
                escaped = false
                skipReturnState = S_AWAIT_TOP_LEVEL
                state = S_SKIP_STRING
              else if isScalarStart(b) then
                skipReturnState = S_AWAIT_TOP_LEVEL
                state = S_SKIP_SCALAR
              else return CutResult.Error(JsonScanException(s"malformed JSON: unexpected '${b.toChar}' at top level"))

          case S_IN_OBJ_KEY =>
            var p = pos
            while p < e && (isWs(a(p)) || a(p) == ',') do p += 1
            pos = p
            if p < e then
              val b = a(p)
              if b == '}' then
                pos = p + 1
                state = S_AWAIT_TOP_LEVEL
                return CutResult.Done(objectStartAt, BytesOffset(pos - callStartPos), acc)
              else if b == '"' then
                keyStartOffset = curOffset
                pos = p + 1
                resetStr()
                state = S_READ_KEY
              else return CutResult.Error(JsonScanException(s"malformed JSON: expected key or '}', got '${b.toChar}'"))

          case S_READ_KEY =>
            var p = pos
            if escaped then
              escaped = false
              appendStrByte(a(p), 8)
              p += 1
            var done = false
            while p < e && !done do
              val b = a(p)
              p += 1
              if b == '"' then done = true
              else if b == '\\' then
                strHasEscape = true
                if p < e then
                  appendStrByte(a(p), 8)
                  p += 1
                else escaped = true
              else appendStrByte(b, 8)
            pos = p
            if done then
              keyKind = matchRootKey()
              state = S_IN_OBJ_COLON

          case S_IN_OBJ_COLON =>
            var p = pos
            while p < e && isWs(a(p)) do p += 1
            pos = p
            if p < e then
              if a(p) == ':' then
                pos = p + 1
                state = S_IN_OBJ_VALUE
              else return CutResult.Error(JsonScanException(s"malformed JSON: expected ':', got '${a(p).toChar}'"))

          case S_IN_OBJ_VALUE =>
            var p = pos
            while p < e && isWs(a(p)) do p += 1
            pos = p
            if p < e then
              val b = a(p)
              if keyKind == KEY_METHOD then acc = acc.copy(method = true)
              (keyKind: @switch) match
                case KEY_ID =>
                  if b == '"' then
                    pos = p + 1
                    resetStr()
                    state = S_READ_ID_STR
                  else if b == '-' || (b >= '0' && b <= '9') then
                    resetStr()
                    state = S_READ_ID_NUM
                  else if b == 'n' then
                    nullIdx = 0
                    nullTarget = NULL_IGNORE
                    nullReturnState = S_IN_OBJ_KEY
                    state = S_READ_NULL
                  else if b == '{' || b == '[' then
                    pos = p + 1
                    depth = 1
                    escaped = false
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_NESTED
                  else return CutResult.Error(JsonScanException(s"malformed JSON: invalid id value '${b.toChar}'"))

                case KEY_RESULT =>
                  if b == '{' || b == '[' then
                    if acc.resultNonNull.isEmpty then acc = acc.copy(resultNonNull = Some(true))
                    pos = p + 1
                    depth = 1
                    escaped = false
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_NESTED
                  else if b == '"' then
                    if acc.resultNonNull.isEmpty then acc = acc.copy(resultNonNull = Some(true))
                    pos = p + 1
                    escaped = false
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_STRING
                  else if b == 'n' then
                    nullIdx = 0
                    nullTarget = NULL_RESULT
                    nullReturnState = S_IN_OBJ_KEY
                    state = S_READ_NULL
                  else if isScalarByte(b) then
                    if acc.resultNonNull.isEmpty then acc = acc.copy(resultNonNull = Some(true))
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_SCALAR
                  else return CutResult.Error(JsonScanException(s"malformed JSON: invalid result value '${b.toChar}'"))

                case KEY_ERROR =>
                  if b == '{' then
                    acc = acc.copy(errorNonNull = true)
                    pos = p + 1
                    state = S_IN_ERR_KEY
                  else if b == 'n' then
                    nullIdx = 0
                    nullTarget = NULL_IGNORE
                    nullReturnState = S_IN_OBJ_KEY
                    state = S_READ_NULL
                  else if b == '[' then
                    acc = acc.copy(errorNonNull = true)
                    pos = p + 1
                    depth = 1
                    escaped = false
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_NESTED
                  else if b == '"' then
                    acc = acc.copy(errorNonNull = true)
                    pos = p + 1
                    escaped = false
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_STRING
                  else if isScalarByte(b) then
                    acc = acc.copy(errorNonNull = true)
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_SCALAR
                  else return CutResult.Error(JsonScanException(s"malformed JSON: invalid error value '${b.toChar}'"))

                case _ =>
                  if b == '{' || b == '[' then
                    pos = p + 1
                    depth = 1
                    escaped = false
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_NESTED
                  else if b == '"' then
                    pos = p + 1
                    escaped = false
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_STRING
                  else if isScalarByte(b) then
                    skipReturnState = S_IN_OBJ_KEY
                    state = S_SKIP_SCALAR
                  else return CutResult.Error(JsonScanException(s"malformed JSON: unexpected value '${b.toChar}'"))

          // ── Hot loop: skip quoted string (zero allocation) ──
          case S_SKIP_STRING =>
            var p = pos
            if escaped then
              escaped = false
              p += 1
            var done = false
            while p < e && !done do
              val b = a(p)
              p += 1
              if b == '"' then done = true
              else if b == '\\' then
                if p < e then p += 1
                else escaped = true
            pos = p
            if done then state = skipReturnState

          // ── Hot loop: skip scalar (number / true / false / null) ──
          case S_SKIP_SCALAR =>
            var p = pos
            while p < e && isScalarByte(a(p)) do p += 1
            pos = p
            if p < e then state = skipReturnState

          // ── Hot loop: skip nested {...} / [...] (zero allocation, zero TextBuffer) ──
          case S_SKIP_NESTED =>
            var p    = pos
            var d    = depth
            var done = false
            while p < e && !done do
              val b = a(p)
              p += 1
              if b == '"' then
                var inStr = true
                while inStr && p < e do
                  val c = a(p)
                  p += 1
                  if c == '"' then inStr = false
                  else if c == '\\' then
                    if p < e then p += 1
                    else escaped = true
                if inStr then
                  depth = d
                  pos = p
                  state = S_SKIP_NESTED_STRING
                  return CutResult.Continue(ScanState.InObject, acc, objectStartAt)
              else if b == '{' || b == '[' then d += 1
              else if b == '}' || b == ']' then
                d -= 1
                if d == 0 then done = true
            depth = d
            pos = p
            if done then state = skipReturnState

          case S_SKIP_NESTED_STRING =>
            var p = pos
            if escaped then
              escaped = false
              p += 1
            var inStr = true
            while inStr && p < e do
              val c = a(p)
              p += 1
              if c == '"' then inStr = false
              else if c == '\\' then
                if p < e then p += 1
                else escaped = true
            pos = p
            if !inStr then state = S_SKIP_NESTED

          // ── Read top-level "id" string ──
          case S_READ_ID_STR =>
            var p = pos
            if escaped then
              escaped = false
              appendStrByte(a(p), 4096)
              p += 1
            var done = false
            while p < e && !done do
              val b = a(p)
              p += 1
              if b == '"' then done = true
              else if b == '\\' then
                strHasEscape = true
                appendStrByte(b, 4096)
                if p < e then
                  appendStrByte(a(p), 4096)
                  p += 1
                else escaped = true
              else appendStrByte(b, 4096)
            pos = p
            if done then
              val from = (keyStartOffset - objectStartParserOffset).toInt
              val to   = (curOffset - objectStartParserOffset).toInt
              val txt  = decodeJsonString(strBuf, strLen, strHasEscape)
              acc = acc.copy(id = Some(IDContext(RequestID.Txt(txt), from, to)))
              state = S_IN_OBJ_KEY

          // ── Read top-level "id" integer ──
          case S_READ_ID_NUM =>
            var p = pos
            while p < e && isScalarByte(a(p)) do
              appendStrByte(a(p), 64)
              p += 1
            pos = p
            if p < e then
              val from = (keyStartOffset - objectStartParserOffset).toInt
              val to   = (curOffset - objectStartParserOffset).toInt
              parseIntStrict() match
                case Right(n) =>
                  acc = acc.copy(id = Some(IDContext(RequestID.Num(n), from, to)))
                  state = S_IN_OBJ_KEY
                case Left(msg) =>
                  return CutResult.Error(JsonScanException(msg))

          // ── Read literal `null` ──
          case S_READ_NULL =>
            var p = pos
            while p < e && nullIdx < 4 do
              if a(p) != NullBytes(nullIdx) then
                return CutResult.Error(JsonScanException(s"malformed JSON: invalid literal at '${a(p).toChar}'"))
              p += 1
              nullIdx += 1
            pos = p
            if nullIdx == 4 then
              if nullTarget == NULL_RESULT && acc.resultNonNull.isEmpty then acc = acc.copy(resultNonNull = Some(false))
              state = nullReturnState

          // ── Inside top-level "error": { ... } ──
          case S_IN_ERR_KEY =>
            var p = pos
            while p < e && (isWs(a(p)) || a(p) == ',') do p += 1
            pos = p
            if p < e then
              val b = a(p)
              if b == '}' then
                pos = p + 1
                state = S_IN_OBJ_KEY
              else if b == '"' then
                pos = p + 1
                resetStr()
                state = S_READ_ERR_KEY
              else return CutResult.Error(JsonScanException(s"malformed JSON in error object: '${b.toChar}'"))

          case S_READ_ERR_KEY =>
            var p = pos
            if escaped then
              escaped = false
              appendStrByte(a(p), 8)
              p += 1
            var done = false
            while p < e && !done do
              val b = a(p)
              p += 1
              if b == '"' then done = true
              else if b == '\\' then
                if p < e then
                  appendStrByte(a(p), 8)
                  p += 1
                else escaped = true
              else appendStrByte(b, 8)
            pos = p
            if done then
              keyKind = matchErrorKey()
              state = S_IN_ERR_COLON

          case S_IN_ERR_COLON =>
            var p = pos
            while p < e && isWs(a(p)) do p += 1
            pos = p
            if p < e then
              if a(p) == ':' then
                pos = p + 1
                state = S_IN_ERR_VALUE
              else return CutResult.Error(JsonScanException(s"malformed JSON in error object: expected ':'"))

          case S_IN_ERR_VALUE =>
            var p = pos
            while p < e && isWs(a(p)) do p += 1
            pos = p
            if p < e then
              val b = a(p)
              if keyKind == KEY_CODE && (b == '-' || (b >= '0' && b <= '9')) then
                resetStr()
                state = S_READ_ERR_CODE
              else if keyKind == KEY_MESSAGE && b == '"' then
                pos = p + 1
                resetStr()
                state = S_READ_ERR_MSG
              else if b == '{' || b == '[' then
                pos = p + 1
                depth = 1
                escaped = false
                skipReturnState = S_IN_ERR_KEY
                state = S_SKIP_NESTED
              else if b == '"' then
                pos = p + 1
                escaped = false
                skipReturnState = S_IN_ERR_KEY
                state = S_SKIP_STRING
              else if isScalarByte(b) then
                skipReturnState = S_IN_ERR_KEY
                state = S_SKIP_SCALAR
              else return CutResult.Error(JsonScanException(s"malformed JSON in error value: '${b.toChar}'"))

          case S_READ_ERR_CODE =>
            var p = pos
            while p < e && isScalarByte(a(p)) do
              appendStrByte(a(p), 64)
              p += 1
            pos = p
            if p < e then
              acc = acc.copy(errorCode = parseIntOpt())
              state = S_IN_ERR_KEY

          case S_READ_ERR_MSG =>
            var p = pos
            if escaped then
              escaped = false
              appendStrByte(a(p), 4096)
              p += 1
            var done = false
            while p < e && !done do
              val b = a(p)
              p += 1
              if b == '"' then done = true
              else if b == '\\' then
                strHasEscape = true
                appendStrByte(b, 4096)
                if p < e then
                  appendStrByte(a(p), 4096)
                  p += 1
                else escaped = true
              else appendStrByte(b, 4096)
            pos = p
            if done then
              acc = acc.copy(errorMessage = Some(decodeJsonString(strBuf, strLen, strHasEscape)))
              state = S_IN_ERR_KEY

      val pubState = if state == S_AWAIT_TOP_LEVEL then ScanState.AwaitTopLevel else ScanState.InObject
      CutResult.Continue(pubState, acc, objectStartAt)
