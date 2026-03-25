package lobster.scanner

import cats.data.Chain
import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import java.nio.charset.StandardCharsets
import lobster.jsonrpc.scanner.JsonObjectDecoder
import lobster.jsonrpc.scanner.JsonScanException
import lobster.jsonrpc.scanner.JsonTokenReader
import lobster.jsonrpc.scanner.NonBlockingJsonScanner
import munit.CatsEffectSuite
import tools.jackson.core.JsonToken

class NonBlockingJsonScannerTest extends CatsEffectSuite:

  // ── Test helpers ─────────────────────────────────────────────────

  case class Obj(id: Option[Int], name: Option[String], raw: String)

  private case class ObjAcc(id: Option[Int] = None, name: Option[String] = None)

  private given JsonObjectDecoder[ObjAcc, Obj] with
    def initAccumulator(): ObjAcc = ObjAcc()
    def handleJsonMember(acc: ObjAcc, key: String, valueType: JsonToken, valueReader: JsonTokenReader): ObjAcc =
      key match
        case "id"   => acc.copy(id = Some(valueReader.readInt))
        case "name" => acc.copy(name = Some(valueReader.readString))
        case _      => acc
    def build(acc: ObjAcc, rawBytes: Chain[Chunk[Byte]]): Obj =
      val bytes = rawBytes.iterator.flatMap(_.iterator).toArray
      Obj(acc.id, acc.name, new String(bytes, StandardCharsets.UTF_8))

  private def objPipe: fs2.Pipe[IO, Byte, Obj] =
    NonBlockingJsonScanner.pipe[IO, ObjAcc, Obj]

  private def scan(json: String): IO[List[Obj]] =
    Stream
      .emits(json.getBytes(StandardCharsets.UTF_8))
      .covary[IO]
      .through(objPipe)
      .compile
      .toList

  private def scanChunked(json: String, chunkSize: Int): IO[List[Obj]] =
    val bytes = json.getBytes(StandardCharsets.UTF_8)
    Stream
      .emits(bytes.grouped(chunkSize).map(Chunk.array).toVector)
      .flatMap(Stream.chunk)
      .covary[IO]
      .through(objPipe)
      .compile
      .toList

  // Splits the JSON at the midpoint; the second half is placed at offset 5 inside a larger
  // backing array so that chunkSlice.offset > 0 in the second processChunk call.
  private def scanWithNonZeroOffset(json: String): IO[List[Obj]] =
    val bytes   = json.getBytes(StandardCharsets.UTF_8)
    val splitAt = math.max(1, bytes.length / 2)
    val chunk1  = Chunk.array(bytes, 0, splitAt)
    val padding = 5
    val backing = new Array[Byte](bytes.length - splitAt + padding)
    System.arraycopy(bytes, splitAt, backing, padding, bytes.length - splitAt)
    val chunk2 = Chunk.ArraySlice(backing, padding, bytes.length - splitAt)
    (Stream.chunk(chunk1) ++ Stream.chunk(chunk2))
      .covary[IO]
      .through(objPipe)
      .compile
      .toList

  // ── Empty stream ───────────────────────────────────────────────

  test("empty stream produces no objects") {
    for results <- scan("")
    yield assertEquals(results.length, 0)
  }

  test("whitespace-only stream produces no objects") {
    for results <- scan("   \n\t  ")
    yield assertEquals(results.length, 0)
  }

  // ── Single object ─────────────────────────────────────────────

  test("single object in one chunk") {
    for results <- scan("""{"id":1,"name":"alice"}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
      assertEquals(results.head.name, Some("alice"))
  }

  test("single object with unknown fields are ignored") {
    for results <- scan("""{"id":1,"name":"bob","extra":"ignored"}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
      assertEquals(results.head.name, Some("bob"))
  }

  // ── Multiple objects in one chunk ─────────────────────────────

  test("two objects concatenated in one chunk") {
    for results <- scan("""{"id":1,"name":"a"}{"id":2,"name":"b"}""")
    yield
      assertEquals(results.length, 2)
      assertEquals(results(0).id, Some(1))
      assertEquals(results(0).name, Some("a"))
      assertEquals(results(1).id, Some(2))
      assertEquals(results(1).name, Some("b"))
  }

  test("three objects separated by whitespace") {
    for results <- scan("""{"id":1,"name":"x"} {"id":2,"name":"y"} {"id":3,"name":"z"}""")
    yield
      assertEquals(results.length, 3)
      assertEquals(results.map(_.id), List(Some(1), Some(2), Some(3)))
  }

  // ── Object spanning multiple chunks ───────────────────────────

  test("single object split across 2-byte chunks") {
    for results <- scanChunked("""{"id":42,"name":"hello"}""", chunkSize = 2)
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(42))
      assertEquals(results.head.name, Some("hello"))
  }

  test("single object split across 1-byte chunks") {
    for results <- scanChunked("""{"id":7,"name":"tiny"}""", chunkSize = 1)
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(7))
      assertEquals(results.head.name, Some("tiny"))
  }

  test("two objects split across 3-byte chunks") {
    for results <- scanChunked("""{"id":1,"name":"first"}{"id":2,"name":"second"}""", chunkSize = 3)
    yield
      assertEquals(results.length, 2)
      assertEquals(results(0).id, Some(1))
      assertEquals(results(1).id, Some(2))
  }

  // ── Nested objects and arrays ─────────────────────────────────

  test("nested object in value does not split the parent") {
    for results <- scan("""{"id":1,"name":"nested","data":{"a":{"b":1}}}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
      assertEquals(results.head.name, Some("nested"))
  }

  test("nested array in value does not split the parent") {
    for results <- scan("""{"id":1,"name":"arr","items":[1,2,[3,4]]}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
  }

  test("deeply nested mixed objects and arrays") {
    for results <- scan("""{"id":1,"name":"deep","payload":{"a":[{"b":{"c":[1,2,3]}}]}}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
      assertEquals(results.head.name, Some("deep"))
  }

  test("nested object spanning multiple chunks") {
    for results <- scanChunked("""{"id":1,"name":"multi","nested":{"x":{"y":{"z":true}}}}""", chunkSize = 4)
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
  }

  test("multiple objects with nested content in small chunks") {
    val json = """{"id":1,"data":{"a":[1,2]}}{"id":2,"data":{"b":{"c":"d"}}}"""
    for results <- scanChunked(json, chunkSize = 5)
    yield
      assertEquals(results.length, 2)
      assertEquals(results(0).id, Some(1))
      assertEquals(results(1).id, Some(2))
  }

  // ── Batch array of objects ────────────────────────────────────

  test("batch array containing one object") {
    for results <- scan("""[{"id":1,"name":"only"}]""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
      assertEquals(results.head.name, Some("only"))
  }

  test("batch array containing multiple objects") {
    for results <- scan("""[{"id":1,"name":"a"},{"id":2,"name":"b"},{"id":3,"name":"c"}]""")
    yield
      assertEquals(results.length, 3)
      assertEquals(results.map(_.id), List(Some(1), Some(2), Some(3)))
      assertEquals(results.map(_.name), List(Some("a"), Some("b"), Some("c")))
  }

  test("batch array split across small chunks") {
    for results <- scanChunked("""[{"id":10,"name":"x"},{"id":20,"name":"y"}]""", chunkSize = 3)
    yield
      assertEquals(results.length, 2)
      assertEquals(results(0).id, Some(10))
      assertEquals(results(1).id, Some(20))
  }

  test("empty batch array produces no objects") {
    for results <- scan("[]")
    yield assertEquals(results.length, 0)
  }

  // ── Mixed: batch array followed by standalone object ──────────

  test("batch array then standalone object in same stream") {
    for results <- scan("""[{"id":1,"name":"batched"}]{"id":2,"name":"standalone"}""")
    yield
      assertEquals(results.length, 2)
      assertEquals(results(0).id, Some(1))
      assertEquals(results(0).name, Some("batched"))
      assertEquals(results(1).id, Some(2))
      assertEquals(results(1).name, Some("standalone"))
  }

  test("standalone object then batch array") {
    for results <- scan("""{"id":1,"name":"solo"}[{"id":2,"name":"first"},{"id":3,"name":"second"}]""")
    yield
      assertEquals(results.length, 3)
      assertEquals(results.map(_.id), List(Some(1), Some(2), Some(3)))
  }

  // ── Raw bytes preservation ────────────────────────────────────

  test("raw bytes match the original JSON for a single object") {
    val json = """{"id":1,"name":"raw"}"""
    for results <- scan(json)
    yield assertEquals(results.head.raw, json)
  }

  test("raw bytes are correct for each object in a concatenated stream") {
    val obj1 = """{"id":1,"name":"first"}"""
    val obj2 = """{"id":2,"name":"second"}"""
    for results <- scan(obj1 + obj2)
    yield
      assertEquals(results(0).raw, obj1)
      assertEquals(results(1).raw, obj2)
  }

  test("raw bytes are correct when split across chunks") {
    val json = """{"id":99,"name":"chunked"}"""
    for results <- scanChunked(json, chunkSize = 4)
    yield assertEquals(results.head.raw, json)
  }

  test("raw bytes are correct for objects inside a batch array") {
    val obj1 = """{"id":1,"name":"a"}"""
    val obj2 = """{"id":2,"name":"b"}"""
    for results <- scan(s"[$obj1,$obj2]")
    yield
      assertEquals(results(0).raw, obj1)
      assertEquals(results(1).raw, obj2)
  }

  test("raw bytes do not contain leading comma for any element in a batch array") {
    val json = """[{"id":1},{"id":2},{"id":3}]"""
    for results <- scan(json)
    yield results.foreach(r => assert(!r.raw.startsWith(","), s"raw started with comma: ${r.raw}"))
  }

  test("raw bytes correct for batch array split across tiny chunks") {
    val obj1 = """{"id":1,"name":"a"}"""
    val obj2 = """{"id":2,"name":"b"}"""
    for results <- scanChunked(s"[$obj1,$obj2]", chunkSize = 3)
    yield
      assertEquals(results(0).raw, obj1)
      assertEquals(results(1).raw, obj2)
  }

  // ── Edge cases ────────────────────────────────────────────────

  test("object with string value containing braces") {
    for results <- scan("""{"id":1,"name":"}{[]}{"}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
      assertEquals(results.head.name, Some("}{[]}{"))
  }

  test("object with empty nested object and array") {
    for results <- scan("""{"id":1,"obj":{},"arr":[]}""")
    yield assertEquals(results.length, 1)
  }

  test("object with numeric values of different types") {
    for results <- scan("""{"id":999,"name":"nums","float":1.5,"neg":-3}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(999))
  }

  test("object with boolean and null values") {
    for results <- scan("""{"id":1,"name":"nulls","flag":true,"nothing":null}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
  }

  test("large number of objects in one chunk") {
    val json = (1 to 50).map(i => s"""{"id":$i,"name":"obj$i"}""").mkString
    for results <- scan(json)
    yield
      assertEquals(results.length, 50)
      assertEquals(results.head.id, Some(1))
      assertEquals(results.last.id, Some(50))
  }

  test("large number of objects split across tiny chunks") {
    val json = (1 to 20).map(i => s"""{"id":$i,"name":"obj$i"}""").mkString
    for results <- scanChunked(json, chunkSize = 2)
    yield
      assertEquals(results.length, 20)
      assertEquals(results.map(_.id), (1 to 20).map(i => Some(i)).toList)
  }

  test("batch array with nested objects split across 1-byte chunks") {
    val json = """[{"id":1,"data":{"nested":true}},{"id":2,"data":{"items":[1,2,3]}}]"""
    for results <- scanChunked(json, chunkSize = 1)
    yield
      assertEquals(results.length, 2)
      assertEquals(results(0).id, Some(1))
      assertEquals(results(1).id, Some(2))
  }

  // ── Truncated / error inputs ───────────────────────────────────

  test("truncated stream missing closing brace fails with JsonScanException") {
    interceptIO[JsonScanException](scan("""{"id":1,"name":"truncated"""")).map { ex =>
      assertEquals(ex.getMessage, "invalid wire response stream: finished mid-object")
    }
  }

  test("truncated stream inside nested object fails with JsonScanException") {
    interceptIO[JsonScanException](scan("""{"id":1,"data":{"nested":true""")).map { ex =>
      assertEquals(ex.getMessage, "invalid wire response stream: finished mid-object")
    }
  }

  // ── Field-order and completeness ──────────────────────────────

  test("object fields in reversed order are decoded correctly") {
    for results <- scan("""{"name":"alice","id":1}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(1))
      assertEquals(results.head.name, Some("alice"))
  }

  test("empty top-level object produces one object with no fields") {
    for results <- scan("{}")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, None)
      assertEquals(results.head.name, None)
      assertEquals(results.head.raw, "{}")
  }

  test("object with no tracked fields is still emitted") {
    for results <- scan("""{"foo":"bar","baz":123}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, None)
      assertEquals(results.head.name, None)
  }

  // ── Consecutive batch arrays ──────────────────────────────────

  test("multiple consecutive batch arrays emit all objects") {
    for results <- scan("""[{"id":1,"name":"a"}][{"id":2,"name":"b"}]""")
    yield
      assertEquals(results.length, 2)
      assertEquals(results.map(_.id), List(Some(1), Some(2)))
  }

  test("multiple consecutive batch arrays with chunking") {
    for results <- scanChunked("""[{"id":1,"name":"x"}][{"id":2,"name":"y"}]""", chunkSize = 3)
    yield
      assertEquals(results.length, 2)
      assertEquals(results.map(_.id), List(Some(1), Some(2)))
  }

  // ── Whitespace padding inside batch arrays ────────────────────

  import scala.concurrent.duration._
  override val munitIOTimeout = 30.minutes

  // ── String encoding ───────────────────────────────────────────

  test("unicode string values are preserved in raw bytes") {
    val json = """{"id":1,"name":"héllo"}"""
    for results <- scan(json)
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.name, Some("héllo"))
      assertEquals(results.head.raw, json)
  }

  test("string with JSON escape sequences is decoded correctly") {
    for results <- scan("""{"id":1,"name":"hello\nworld"}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.name, Some("hello\nworld"))
  }

  test("string with escaped quotes is decoded correctly") {
    for results <- scan("""{"id":1,"name":"say \"hi\""}""")
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.name, Some("""say "hi""""))
  }

  // ── Non-zero backing-array offset ─────────────────────────────

  test("raw bytes are correct when second chunk has non-zero backing-array offset") {
    val json = """{"id":42,"name":"offset-test"}"""
    for results <- scanWithNonZeroOffset(json)
    yield
      assertEquals(results.length, 1)
      assertEquals(results.head.id, Some(42))
      assertEquals(results.head.raw, json)
  }

  test("two objects correct when second chunk has non-zero backing-array offset") {
    val json = """{"id":1,"name":"first"}{"id":2,"name":"second"}"""
    for results <- scanWithNonZeroOffset(json)
    yield
      assertEquals(results.length, 2)
      assertEquals(results(0).id, Some(1))
      assertEquals(results(1).id, Some(2))
  }
