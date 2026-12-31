// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import lobster.remotes.Store.Entry

class StoreEntryTest extends munit.CatsEffectSuite:
  private val json     = """{ "result":"é"}"""
  private val body     = json.getBytes(UTF_8)
  private val response = ResponseStream.Materialized(Chunk.array(body))

  test("cache fills remove the root ID and replay each caller's ID for V1 and V2 backends") {
    val result   = """"result":{"id":7,"label":"é","value":1.00}"""
    val version  = """"jsonrpc":"2.0""""
    val expected = s"{$version,$result}"
    List(
      Version.V1 -> s"""{"result":{"id":7,"label":"é","value":1.00},"error":null,"id":7}""",
      Version.V1 -> s"""{"error":null,"id":7,$result}""",
      Version.V2 -> s"""{"id":7,$version,$result}""",
      Version.V2 -> s"""{$version,"id" : "é\\"x",$result}""",
      Version.V2 -> s"""{$version,$result, "id":-72}"""
    ).traverse_ { (backend, input) =>
      val chunks = Stream.emits(input.getBytes(UTF_8)).chunkN(1).unchunks
      for
        collected <- ResponseStream.decode(chunks, backend, None).collectSuccessful(1024).compile.lastOrError
        entry   = Entry(collected.materialize.getOrElse(fail(input)))
        _       = assertEquals(new String(entry.response.bytes.toArray, UTF_8), expected, input)
        encoded = entry.encode.getOrElse(fail("encoding failed")).toArray
        stored  = Entry.decode(encoded, 1024).getOrElse(fail("decoding failed"))
        text <- stored.response.replay(RequestID.Txt("42")).collectSuccessful(1024).compile.lastOrError
        num  <- stored.response.replay(RequestID.Num(42)).collectSuccessful(1024).compile.lastOrError
      yield
        assertEquals(new String(text.bytes, UTF_8), s"""{"id":"42",$version,$result}""")
        assertEquals(new String(num.bytes, UTF_8), s"""{"id":42,$version,$result}""")
    }
  }

  // Independent v2 fixture: producer "old", no upstream, no ID or positions.
  private def v2: Array[Byte] = ByteBuffer
    .allocate(23 + body.length)
    .put("LBST".getBytes(UTF_8))
    .putInt(2)
    .putInt(body.length)
    .putInt(3)
    .putInt(-1)
    .put("old".getBytes(UTF_8))
    .put(body)
    .array()

  test("the v2 header has no ID offsets and replay shares the stored array") {
    val value = v2
    val entry = Entry.decode(value, body.length).getOrElse(fail("missing v2 entry"))
    assertEquals(entry, Entry(response, "old"))
    assertEquals(entry.encode.map(_.toList), Some(value.toList))
    entry.response.replay(RequestID.Num(7)).encode(Shape.Single).compile.lastOrError.map { chunk =>
      assert(chunk.toArraySlice.values eq value)
      assertEquals(chunk.toArraySlice.offset, 24)
      assertEquals(chunk.toList, body.drop(1).toList)
    }
  }

  test("a split response keeps its build, upstream and exact JSON when replayed with a text ID") {
    val input  = """{"id":7, "result":"é"}""".getBytes(UTF_8)
    val chunks = Stream.chunk(Chunk.array(input.take(5))) ++ Stream.chunk(Chunk.array(input.drop(5)))
    for
      collected <- ResponseStream
        .decode(chunks, Version.V2, Some("nœud"))
        .collectSuccessful(input.length)
        .compile
        .lastOrError
      entry   = Entry(collected.materialize.getOrElse(fail("invalid response")))
      value   = entry.encode.getOrElse(fail("encoding failed")).toArray
      decoded = Entry.decode(value, body.length).getOrElse(fail("decoding failed"))
      replay <- decoded.response.replay(RequestID.Txt("new")).collectSuccessful(1024).compile.lastOrError
    yield
      assertEquals(decoded.writtenBy, s"${BuildInfo.version}; sha=${BuildInfo.sha}")
      assertEquals(replay.upstream, Some("nœud"))
      assertEquals(new String(replay.bytes, UTF_8), """{"id":"new", "result":"é"}""")
  }

  test("v1, unknown versions, bad lengths and oversized or truncated values are misses") {
    val value = v2
    assertEquals(Entry.decode(value, body.length - 1), None)
    value.indices.foreach(n => assertEquals(Entry.decode(value.take(n), 1024), None))
    List(
      0  -> 0,
      4  -> 1,
      4  -> 3,
      8  -> -1,
      12 -> -1,
      12 -> 0,
      12 -> Int.MaxValue,
      16 -> -2,
      16 -> Int.MaxValue
    ).foreach { (offset, number) =>
      val malformed = ByteBuffer.wrap(v2).putInt(offset, number).array()
      assertEquals(Entry.decode(malformed, 1024), None)
    }
    List(20, 23, value.length - 1).foreach(i =>
      assertEquals(Entry.decode(ByteBuffer.wrap(v2).put(i, 0xff.toByte).array(), 1024), None)
    )
    assertEquals(Entry(response.copy(upstream = Some("a" * 65536))).encode, None)
  }

  test("missing, null and duplicate root IDs never produce a stored response") {
    List(
      """{"result":{"id":7}}""",
      """{"id":7,"result":0,"id":7}""",
      """{"id":null,"id":7,"result":0}""",
      """{"id":null,"result":0}"""
    ).traverse_ { text =>
      ResponseStream
        .decode(Stream.emits(text.getBytes(UTF_8)), Version.V2, None)
        .collectSuccessful(1024)
        .compile
        .toList
        .map(hits => assertEquals(hits.flatMap(_.materialize), Nil, text))
    }
  }
