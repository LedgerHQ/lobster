// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import fs2.Chunk
import fs2.Stream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import lobster.remotes.Store.Entry

class StoreEntryTest extends munit.CatsEffectSuite:
  private val json     = """{"id":7, "result":"é"}"""
  private val body     = json.getBytes(UTF_8)
  private val response = ResponseStream.Materialized(Chunk.array(body), (1, 7))

  // Independent v1 fixture: producer "old", no upstream. A build change must not invalidate it.
  private def v1: Array[Byte] = ByteBuffer
    .allocate(31 + body.length)
    .put("LBST".getBytes(UTF_8))
    .putInt(1)
    .putInt(body.length)
    .putInt(1)
    .putInt(7)
    .putInt(3)
    .putInt(-1)
    .put("old".getBytes(UTF_8))
    .put(body)
    .array()

  test("v1 is stable across builds and identical IDs reuse the stored array") {
    val value = v1
    val entry = Entry.decode(value, body.length).getOrElse(fail("missing v1 entry"))
    assertEquals(entry, Entry(response, "old"))
    assertEquals(entry.encode.map(_.toList), Some(value.toList))
    entry.response.replay(RequestID.Num(7)).encode(Shape.Single).compile.lastOrError.map { chunk =>
      assert(chunk.toArraySlice.values eq value)
      assertEquals(chunk.toArraySlice.offset, 31)
      assertEquals(chunk.toList, body.toList)
    }
  }

  test("a split response keeps its build, upstream and exact JSON when replayed with a text ID") {
    val chunks = Stream.chunk(Chunk.array(body.take(5))) ++ Stream.chunk(Chunk.array(body.drop(5)))
    for
      collected <- ResponseStream
        .decode(chunks, Version.V2, Some("nœud"))
        .collectSuccessful(body.length)
        .compile
        .lastOrError
      entry   = Entry(collected.materialize)
      value   = entry.encode.getOrElse(fail("encoding failed")).toArray
      decoded = Entry.decode(value, body.length).getOrElse(fail("decoding failed"))
      replay <- decoded.response.replay(RequestID.Txt("new")).collectSuccessful(1024).compile.lastOrError
    yield
      assertEquals(decoded.writtenBy, s"${BuildInfo.version}; sha=${BuildInfo.sha}")
      assertEquals(replay.upstream, Some("nœud"))
      assertEquals(new String(replay.bytes, UTF_8), """{"id":"new", "result":"é"}""")
  }

  test("unknown versions, bad lengths, invalid bounds and oversized or truncated values are misses") {
    val value = v1
    assertEquals(Entry.decode(value, body.length - 1), None)
    value.indices.foreach(n => assertEquals(Entry.decode(value.take(n), 1024), None))
    List(
      0  -> 0,
      4  -> 2,
      8  -> -1,
      12 -> -1,
      16 -> 1,
      16 -> 999,
      20 -> 0,
      20 -> Int.MaxValue,
      24 -> -2,
      24 -> Int.MaxValue
    ).foreach { (offset, number) =>
      val malformed = ByteBuffer.wrap(v1).putInt(offset, number).array()
      assertEquals(Entry.decode(malformed, 1024), None)
    }
    assertEquals(Entry.decode(ByteBuffer.wrap(v1).put(28, 0xff.toByte).array(), 1024), None)
    assertEquals(Entry(response.copy(bounds = (1, 1))).encode, None)
    assertEquals(Entry(response.copy(upstream = Some("a" * 65536))).encode, None)
  }
