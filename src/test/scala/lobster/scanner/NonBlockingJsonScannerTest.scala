// SPDX-FileCopyrightText: 2024 Ledger SAS
// SPDX-License-Identifier: Apache-2.0

package lobster.scanner

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import java.nio.charset.StandardCharsets
import lobster.ErrorSource
import lobster.IDContext
import lobster.RequestID
import lobster.ResponseFrame
import lobster.streams.decode
import munit.CatsEffectSuite

class NonBlockingJsonScannerTest extends CatsEffectSuite:

  // ── Test helpers ─────────────────────────────────────────────────

  private def scan(json: String): IO[List[ResponseFrame]] =
    Stream
      .emits(json.getBytes(StandardCharsets.UTF_8))
      .covary[IO]
      .through(decode)
      .compile
      .toList

  private def scanChunked(json: String, chunkSize: Int): IO[List[ResponseFrame]] =
    val bytes = json.getBytes(StandardCharsets.UTF_8)
    Stream
      .emits(bytes.grouped(chunkSize).map(Chunk.array).toVector)
      .flatMap(Stream.chunk)
      .covary[IO]
      .through(decode)
      .compile
      .toList

  // Splits the JSON at the midpoint; the second half is placed at offset 5 inside a larger
  // backing array so that chunkSlice.offset > 0 in the second processChunk call.
  private def scanWithNonZeroOffset(json: String): IO[List[ResponseFrame]] =
    val bytes   = json.getBytes(StandardCharsets.UTF_8)
    val splitAt = math.max(1, bytes.length / 2)
    val chunk1  = Chunk.array(bytes, 0, splitAt)
    val padding = 5
    val backing = new Array[Byte](bytes.length - splitAt + padding)
    System.arraycopy(bytes, splitAt, backing, padding, bytes.length - splitAt)
    val chunk2 = Chunk.ArraySlice(backing, padding, bytes.length - splitAt)
    (Stream.chunk(chunk1) ++ Stream.chunk(chunk2))
      .covary[IO]
      .through(decode)
      .compile
      .toList

  // Number of complete objects (each BodyEnd or Error = one object boundary)
  private def objectCount(frames: List[ResponseFrame]): Int =
    frames.count:
      case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd => true
      case _                                                        => false

  // IDs from boundary frames
  private def ids(frames: List[ResponseFrame]): List[Option[RequestID]] =
    frames.collect:
      case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _)      => Some(ctx.value)
      case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, _) => Some(ctx.value)

  // Concatenates all raw bytes from a list of frames (spanning one complete object)
  private def rawBytesOf(frames: List[ResponseFrame]): String =
    val bytes = frames.flatMap(_.bytes.toArray.toSeq)
    new String(bytes.toArray, StandardCharsets.UTF_8)

  // For each completed object, returns the substring identified by its IDContext bounds.
  private def idSlices(frames: List[ResponseFrame]): List[String] =
    groupByObject(frames).flatMap { group =>
      val combined = group.flatMap(_.bytes.toArray.toSeq)
      val ctxOpt   = group.collectFirst {
        case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _)      => ctx
        case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, _) => ctx
      }
      ctxOpt.map(ctx => new String(combined.slice(ctx.from, ctx.to).toArray, StandardCharsets.UTF_8))
    }

  // Groups frames by object boundary (BodyEnd or ErrorBodyEnd closes a group)
  private def groupByObject(frames: List[ResponseFrame]): List[List[ResponseFrame]] =
    frames
      .foldLeft(List.empty[List[ResponseFrame]] -> List.empty[ResponseFrame]):
        case ((groups, current), frame) =>
          frame match
            case _: ResponseFrame.BodyEnd | _: ResponseFrame.ErrorBodyEnd =>
              ((current :+ frame) :: groups, List.empty)
            case _ =>
              (groups, current :+ frame)
      ._1
      .reverse

  // JSON-RPC response builders
  private def ok(id: Int, result: String = "\"ok\""): String =
    s"""{"id":$id,"result":$result,"jsonrpc":"2.0"}"""

  private def errResp(id: Int): String =
    s"""{"id":$id,"error":{"code":-1,"message":"fail"},"jsonrpc":"2.0"}"""

  private def numId(i: Int): Option[RequestID] = Some(RequestID.Num(i))

  // ── Empty stream ───────────────────────────────────────────────

  test("empty stream produces no objects") {
    for frames <- scan("")
    yield assertEquals(objectCount(frames), 0)
  }

  test("whitespace-only stream produces no objects") {
    for frames <- scan("   \n\t  ")
    yield assertEquals(objectCount(frames), 0)
  }

  // ── Single object ─────────────────────────────────────────────

  test("single success response in one chunk") {
    for frames <- scan(ok(1))
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
      assert(!frames.exists(_.isError))
  }

  test("single error response in one chunk") {
    for frames <- scan(errResp(1))
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
      assert(frames.exists(_.isError))
  }

  test("unknown fields in a response are ignored") {
    for frames <- scan("""{"id":1,"result":"bob","extra":"ignored","jsonrpc":"2.0"}""")
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
  }

  // ── Multiple objects in one chunk ─────────────────────────────

  test("two success responses concatenated in one chunk") {
    for frames <- scan(ok(1) + ok(2))
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(1), numId(2)))
  }

  test("three responses separated by whitespace") {
    for frames <- scan(s"${ok(1)} ${ok(2)} ${errResp(3)}")
    yield
      assertEquals(objectCount(frames), 3)
      assertEquals(ids(frames), List(numId(1), numId(2), numId(3)))
  }

  // ── Object spanning multiple chunks ───────────────────────────

  test("single response split across 2-byte chunks") {
    for frames <- scanChunked(ok(42), chunkSize = 2)
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(42)))
  }

  test("single response split across 1-byte chunks") {
    for frames <- scanChunked(ok(7), chunkSize = 1)
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(7)))
  }

  test("two responses split across 3-byte chunks") {
    for frames <- scanChunked(ok(1) + ok(2), chunkSize = 3)
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(1), numId(2)))
  }

  // ── Nested objects and arrays ─────────────────────────────────

  test("nested object in result does not split the parent") {
    for frames <- scan("""{"id":1,"result":{"a":{"b":1}},"jsonrpc":"2.0"}""")
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
  }

  test("nested array in result does not split the parent") {
    for frames <- scan("""{"id":1,"result":[1,2,[3,4]],"jsonrpc":"2.0"}""")
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
  }

  test("deeply nested mixed objects and arrays") {
    for frames <- scan("""{"id":1,"result":{"a":[{"b":{"c":[1,2,3]}}]},"jsonrpc":"2.0"}""")
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
  }

  test("nested object spanning multiple chunks") {
    for frames <- scanChunked("""{"id":1,"result":{"x":{"y":{"z":true}}},"jsonrpc":"2.0"}""", chunkSize = 4)
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
  }

  test("multiple responses with nested content in small chunks") {
    val json = ok(1, """{"a":[1,2]}""") + ok(2, """{"b":{"c":"d"}}""")
    for frames <- scanChunked(json, chunkSize = 5)
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(1), numId(2)))
  }

  // ── Batch array of objects ────────────────────────────────────

  test("batch array containing one object") {
    for frames <- scan(s"[${ok(1)}]")
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
  }

  test("batch array containing multiple objects") {
    for frames <- scan(s"[${ok(1)},${ok(2)},${ok(3)}]")
    yield
      assertEquals(objectCount(frames), 3)
      assertEquals(ids(frames), List(numId(1), numId(2), numId(3)))
  }

  test("IDContext bounds point at the actual id token in every batch element") {
    // Regression: the structural `,` between array elements caused objectStartParserOffset to be
    // captured one byte (or more, with whitespace) before `{`, making ctx.from/to off by one for
    // every non-first element. The bug never surfaced in id-extraction tests because they only
    // assert ctx.value; it corrupted the cached id range used by Cached on a warm hit.
    for frames <- scan(s"[${ok(1)},${ok(2)},${ok(3)}]")
    yield assertEquals(idSlices(frames), List(""""id":1""", """"id":2""", """"id":3"""))
  }

  test("IDContext bounds tolerate whitespace between array elements") {
    for frames <- scan(s"[${ok(1)} , ${ok(2)}]")
    yield assertEquals(idSlices(frames), List(""""id":1""", """"id":2"""))
  }

  test("batch array split across small chunks") {
    for frames <- scanChunked(s"[${ok(10)},${ok(20)}]", chunkSize = 3)
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(10), numId(20)))
  }

  test("empty batch array produces no objects") {
    for frames <- scan("[]")
    yield assertEquals(objectCount(frames), 0)
  }

  // ── Mixed: batch array followed by standalone object ──────────

  test("batch array then standalone object in same stream") {
    for frames <- scan(s"[${ok(1)}]${ok(2)}")
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(1), numId(2)))
  }

  test("standalone object then batch array") {
    for frames <- scan(s"${ok(1)}[${ok(2)},${ok(3)}]")
    yield
      assertEquals(objectCount(frames), 3)
      assertEquals(ids(frames), List(numId(1), numId(2), numId(3)))
  }

  // ── Raw bytes preservation ────────────────────────────────────

  test("raw bytes match the original JSON for a single error response") {
    val json = errResp(1)
    for frames <- scan(json)
    yield assertEquals(rawBytesOf(frames), json)
  }

  test("raw bytes are correct for each object in a concatenated stream") {
    val r1 = errResp(1)
    val r2 = errResp(2)
    for frames <- scan(r1 + r2)
    yield
      val groups = groupByObject(frames)
      assertEquals(groups.length, 2)
      assertEquals(rawBytesOf(groups(0)), r1)
      assertEquals(rawBytesOf(groups(1)), r2)
  }

  test("raw bytes are correct when split across chunks") {
    val json = errResp(99)
    for frames <- scanChunked(json, chunkSize = 4)
    yield assertEquals(rawBytesOf(frames), json)
  }

  test("raw bytes are correct for objects inside a batch array") {
    val r1 = errResp(1)
    val r2 = errResp(2)
    for frames <- scan(s"[$r1,$r2]")
    yield
      val groups = groupByObject(frames)
      assertEquals(groups.length, 2)
      assertEquals(rawBytesOf(groups(0)), r1)
      assertEquals(rawBytesOf(groups(1)), r2)
  }

  test("raw bytes do not contain leading comma for any element in a batch array") {
    for frames <- scan(s"[${errResp(1)},${errResp(2)},${errResp(3)}]")
    yield groupByObject(frames).foreach { g =>
      val raw = rawBytesOf(g)
      assert(!raw.startsWith(","), s"raw started with comma: $raw")
    }
  }

  test("raw bytes correct for batch array split across tiny chunks") {
    val r1 = errResp(1)
    val r2 = errResp(2)
    for frames <- scanChunked(s"[$r1,$r2]", chunkSize = 3)
    yield
      val groups = groupByObject(frames)
      assertEquals(groups.length, 2)
      assertEquals(rawBytesOf(groups(0)), r1)
      assertEquals(rawBytesOf(groups(1)), r2)
  }

  // ── Edge cases ────────────────────────────────────────────────

  test("response with string value containing braces") {
    for frames <- scan("""{"id":1,"result":"}{[]}{"," jsonrpc":"2.0"}""")
    yield assertEquals(objectCount(frames), 1)
  }

  test("response with empty nested object and array in result") {
    for frames <- scan("""{"id":1,"result":{"obj":{},"arr":[]},"jsonrpc":"2.0"}""")
    yield assertEquals(objectCount(frames), 1)
  }

  test("response with numeric values of different types") {
    for frames <- scan("""{"id":999,"result":{"float":1.5,"neg":-3},"jsonrpc":"2.0"}""")
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(999)))
  }

  test("response with boolean and null in result") {
    for frames <- scan("""{"id":1,"result":{"flag":true,"nothing":null},"jsonrpc":"2.0"}""")
    yield assertEquals(objectCount(frames), 1)
  }

  test("large number of objects in one chunk") {
    val json = (1 to 50).map(ok(_)).mkString
    for frames <- scan(json)
    yield
      assertEquals(objectCount(frames), 50)
      assertEquals(ids(frames).head, numId(1))
      assertEquals(ids(frames).last, numId(50))
  }

  test("large number of objects split across tiny chunks") {
    val json = (1 to 20).map(ok(_)).mkString
    for frames <- scanChunked(json, chunkSize = 2)
    yield
      assertEquals(objectCount(frames), 20)
      assertEquals(ids(frames), (1 to 20).map(numId).toList)
  }

  test("batch array with nested objects split across 1-byte chunks") {
    val json = s"""[${ok(1, """{"nested":true}""")},${ok(2, """{"items":[1,2,3]}""")}]"""
    for frames <- scanChunked(json, chunkSize = 1)
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(1), numId(2)))
  }

  // ── Truncated / error inputs ───────────────────────────────────

  test("truncated stream missing closing brace fails with JsonScanException") {
    interceptIO[JsonScanException](scan("""{"id":1,"result":"truncated"""")).map { ex =>
      assertEquals(ex.getMessage, "invalid wire response stream: finished mid-object")
    }
  }

  test("truncated stream inside nested object fails with JsonScanException") {
    interceptIO[JsonScanException](scan("""{"id":1,"result":{"nested":true""")).map { ex =>
      assertEquals(ex.getMessage, "invalid wire response stream: finished mid-object")
    }
  }

  // ── Field-order ────────────────────────────────────────────────

  test("id field after result is decoded correctly") {
    for frames <- scan("""{"result":"ok","id":1,"jsonrpc":"2.0"}""")
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
  }

  test("IDContext bounds point at the actual id token when id is not the first field") {
    for frames <- scan("""{"result":"ok","id":1,"jsonrpc":"2.0"}""")
    yield assertEquals(idSlices(frames), List(""""id":1"""))
  }

  test("IDContext bounds point at the actual id token when id is the last field") {
    for frames <- scan("""{"jsonrpc":"2.0","result":"ok","id":42}""")
    yield assertEquals(idSlices(frames), List(""""id":42"""))
  }

  test("IDContext bounds point at the actual id token across a batch when id is not first") {
    val payload = """[{"result":"ok","id":1,"jsonrpc":"2.0"},{"result":"ok","id":2,"jsonrpc":"2.0"}]"""
    for frames <- scan(payload)
    yield assertEquals(idSlices(frames), List(""""id":1""", """"id":2"""))
  }

  test("IDContext bounds tolerate whitespace between fields when id is not first") {
    for frames <- scan("""{"result":"ok", "id":1 , "jsonrpc":"2.0"}""")
    yield assertEquals(idSlices(frames), List(""""id":1"""))
  }

  test("IDContext bounds tolerate newlines and tabs between fields when id is not first") {
    val json = "{\n  \"result\": \"ok\",\n  \"id\": 7,\n\t\"jsonrpc\": \"2.0\"\n}"
    for frames <- scan(json)
    yield assertEquals(idSlices(frames), List("\"id\": 7"))
  }

  test("IDContext bounds correct when id is not first and split across 1-byte chunks") {
    for frames <- scanChunked("""{"result":"ok","id":42,"jsonrpc":"2.0"}""", chunkSize = 1)
    yield assertEquals(idSlices(frames), List(""""id":42"""))
  }

  test("IDContext bounds correct when id is not first and split across 3-byte chunks") {
    for frames <- scanChunked("""{"result":"ok","id":42,"jsonrpc":"2.0"}""", chunkSize = 3)
    yield assertEquals(idSlices(frames), List(""""id":42"""))
  }

  test("IDContext bounds correct for string id not first across chunks") {
    for frames <- scanChunked("""{"result":"ok","id":"abc-123","jsonrpc":"2.0"}""", chunkSize = 4)
    yield assertEquals(idSlices(frames), List(""""id":"abc-123""""))
  }

  test("IDContext bounds correct when id is preceded by a nested object field") {
    val json = """{"result":{"a":1,"b":[2,3]},"id":99,"jsonrpc":"2.0"}"""
    for frames <- scan(json)
    yield assertEquals(idSlices(frames), List(""""id":99"""))
  }

  test("response with null result is buffered as error") {
    for frames <- scan("""{"id":1,"result":null,"jsonrpc":"2.0"}""")
    yield
      assertEquals(objectCount(frames), 1)
      assert(frames.exists(_.isError))
  }

  test("response with no result and no error field is a synthetic error") {
    for frames <- scan("""{"id":1,"jsonrpc":"2.0"}""")
    yield
      assertEquals(objectCount(frames), 1)
      assert(frames.exists(_.isError))
  }

  // ── Consecutive batch arrays ──────────────────────────────────

  test("multiple consecutive batch arrays emit all objects") {
    for frames <- scan(s"[${ok(1)}][${ok(2)}]")
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(1), numId(2)))
  }

  test("multiple consecutive batch arrays with chunking") {
    for frames <- scanChunked(s"[${ok(1)}][${ok(2)}]", chunkSize = 3)
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(1), numId(2)))
  }

  import scala.concurrent.duration.*
  override val munitIOTimeout = 30.minutes

  // ── String encoding ───────────────────────────────────────────

  test("unicode string values are preserved in raw bytes") {
    val json = errResp(1).replace("\"fail\"", "\"héllo\"")
    for frames <- scan(json)
    yield assertEquals(rawBytesOf(frames), json)
  }

  test("string with JSON escape sequences is decoded correctly") {
    for frames <- scan("""{"id":1,"result":"hello\nworld","jsonrpc":"2.0"}""")
    yield assertEquals(objectCount(frames), 1)
  }

  test("string with escaped quotes is decoded correctly") {
    for frames <- scan("""{"id":1,"result":"say \"hi\"","jsonrpc":"2.0"}""")
    yield assertEquals(objectCount(frames), 1)
  }

  // ── Deep nesting (BSC debug_traceTransaction regression) ──────

  test("result with 10000 levels of nesting is scanned successfully") {
    val innermost = """"value":1"""
    val nested    = (0 until 10000).foldLeft(innermost)((acc, _) => s""""calls":{$acc}""")
    val json      = s"""{"id":1,"result":{$nested},"jsonrpc":"2.0"}"""
    for frames <- scan(json)
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(ids(frames), List(numId(1)))
  }

  // ── Non-zero backing-array offset ─────────────────────────────

  test("raw bytes are correct when second chunk has non-zero backing-array offset") {
    val json = errResp(42)
    for frames <- scanWithNonZeroOffset(json)
    yield
      assertEquals(objectCount(frames), 1)
      assertEquals(rawBytesOf(frames), json)
  }

  test("two objects correct when second chunk has non-zero backing-array offset") {
    for frames <- scanWithNonZeroOffset(ok(1) + ok(2))
    yield
      assertEquals(objectCount(frames), 2)
      assertEquals(ids(frames), List(numId(1), numId(2)))
  }

  // ── Error code & message extraction ───────────────────────────

  test("extracts error code and message across chunk boundaries and streams body") {
    val json = """{"jsonrpc":"2.0","id":7,"error":{"code":-32015,"message":"execution reverted"}}"""
    for frames <- scanChunked(json, chunkSize = 3)
    yield
      assert(frames.forall(_.isError))
      assertEquals(rawBytesOf(frames), json)
      assert(frames.exists(_.isInstanceOf[ResponseFrame.ErrorBody]), s"expected streamed ErrorBody frames, got $frames")
      frames.last match
        case ResponseFrame.ErrorBodyEnd(_, ctx: IDContext.Found, err) =>
          assertEquals(ctx.value, RequestID.Num(7))
          assertEquals(err.source, ErrorSource.Node)
          assertEquals(err.code, Some(-32015))
          assertEquals(err.message, Some("execution reverted"))
        case other => fail(s"expected ErrorBodyEnd frame, got $other")
  }

  test("ignores nested code/message inside error.data") {
    val json =
      """{"jsonrpc":"2.0","id":1,"error":{"data":{"code":999,"message":"nested","arr":[{"code":888}]},"code":-32000,"message":"top"}}"""
    for frames <- scanChunked(json, chunkSize = 5)
    yield frames.last match
      case ResponseFrame.ErrorBodyEnd(_, _, err) =>
        assertEquals(err.code, Some(-32000))
        assertEquals(err.message, Some("top"))
      case other => fail(s"expected ErrorBodyEnd frame, got $other")
  }

  test("extracts error code even when message is missing or null") {
    val missing = """{"jsonrpc":"2.0","id":1,"error":{"code":32015}}"""
    val nulled  = """{"jsonrpc":"2.0","id":2,"error":{"code":-32015,"message":null}}"""
    for
      f1 <- scanChunked(missing, chunkSize = 4)
      f2 <- scanChunked(nulled, chunkSize = 4)
    yield
      f1.last match
        case ResponseFrame.ErrorBodyEnd(_, _, err) =>
          assertEquals(err.code, Some(32015))
          assertEquals(err.message, None)
        case other => fail(s"expected ErrorBodyEnd frame, got $other")
      f2.last match
        case ResponseFrame.ErrorBodyEnd(_, _, err) =>
          assertEquals(err.code, Some(-32015))
          assertEquals(err.message, None)
        case other => fail(s"expected ErrorBodyEnd frame, got $other")
  }

  test("handles non-object error value without crashing") {
    val json = """{"jsonrpc":"2.0","id":1,"error":"plain string error"}"""
    for frames <- scanChunked(json, chunkSize = 4)
    yield frames.last match
      case ResponseFrame.ErrorBodyEnd(_, _, err) =>
        assertEquals(err.code, None)
        assertEquals(err.message, None)
      case other => fail(s"expected ErrorBodyEnd frame, got $other")
  }

  // ── Chunk preservation & partial flush on exception ───────────

  test("single response coalesces into one byte chunk through evalTapChunk and encode") {
    import lobster.Shape
    import lobster.streams.encode
    val json = ok(1)
    Stream
      .chunk(Chunk.array(json.getBytes(StandardCharsets.UTF_8)))
      .covary[IO]
      .through(decode)
      .evalTapChunk(_ => IO.unit)
      .through(encode(Shape.Single))
      .compile
      .toList
      .map { chunks =>
        assertEquals(chunks.size, 1)
        assertEquals(new String(chunks.head.toArray, StandardCharsets.UTF_8), json)
      }
  }

  test("batch in one input chunk coalesces into two byte chunks through evalTapChunk and encode") {
    import lobster.Shape
    import lobster.streams.encode
    val json = s"[${ok(1)},${ok(2)},${ok(3)}]"
    Stream
      .chunk(Chunk.array(json.getBytes(StandardCharsets.UTF_8)))
      .covary[IO]
      .through(decode)
      .evalTapChunk(_ => IO.unit)
      .through(encode(Shape.Multiple))
      .compile
      .toList
      .map { chunks =>
        assertEquals(chunks.size, 2)
        assertEquals(new String(Chunk.concat(chunks).toArray, StandardCharsets.UTF_8), json)
      }
  }

  test("streaming Body chunk in batch encode passes through without copying") {
    import lobster.Shape
    import lobster.streams.encode
    val bodyChunk = Chunk.array(""""payload"""".getBytes(StandardCharsets.UTF_8))
    val frames    =
      Stream.emit(
        ResponseFrame.Header(Chunk.array("""{"id":1,"result":""".getBytes(StandardCharsets.UTF_8)), IDContext.Pending)
      ) ++
        Stream.emit(ResponseFrame.Body(bodyChunk, IDContext.Pending)) ++
        Stream.emit(ResponseFrame.BodyEnd(Chunk.array("}".getBytes(StandardCharsets.UTF_8)), IDContext.Absent))
    frames
      .through(encode(Shape.Multiple))
      .compile
      .toList
      .map { chunks =>
        assert(chunks.exists(_ eq bodyChunk), "expected Body chunk to pass through without copying")
      }
  }

  test("valid object preceding an overflow id in the same chunk is flushed before failing") {
    val json = s"""[${ok(1)},{"id":2147483648,"result":"ok","jsonrpc":"2.0"}]"""
    for
      seen <- IO.ref(List.empty[RequestID])
      res  <- Stream
        .chunk(Chunk.array(json.getBytes(StandardCharsets.UTF_8)))
        .covary[IO]
        .through(decode)
        .evalTap {
          case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _) => seen.update(_ :+ ctx.value)
          case _                                                 => IO.unit
        }
        .compile
        .drain
        .attempt
      ids <- seen.get
    yield
      assert(res.isLeft, "expected overflow id to fail the stream")
      assertEquals(ids, List(RequestID.Num(1)))
  }
