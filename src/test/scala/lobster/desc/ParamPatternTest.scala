// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import io.circe.Json
import io.circe.syntax.*

class ParamPatternTest extends munit.FunSuite {

  private def text(regex: String): ParamPattern = ParamPattern.Text(RegexPattern(regex))

  test("a text param pattern reads strings, numbers and booleans, and sees a missing or null param as empty") {
    assert(text("latest").matches(Some("latest".asJson)))
    assert(text("1.*").matches(Some(12.asJson)))
    assert(text("true").matches(Some(true.asJson)))
    assert(text("").matches(None))
    assert(text("").matches(Some(Json.Null)))
    assert(!text("").matches(Some("x".asJson)))
    assert(ParamPattern.Literal("true").matches(Some(true.asJson)))
    assert(!ParamPattern.Literal("true").matches(Some(false.asJson)))
  }

  test("an object param pattern needs all its keys and ignores the others") {
    val pattern = ParamPattern.Obj(Map("to" -> text("0xa.*"), "data" -> text(".*")))
    assert(pattern.matches(Some(Json.obj("to" := "0xab", "data" := "0x", "from" := "0x1"))))
    assert(!pattern.matches(Some(Json.obj("to" := "0xab"))))
    assert(!pattern.matches(Some(Json.obj("to" := "0xb", "data" := "0x"))))
    assert(!pattern.matches(Some("0xab".asJson)))
    assert(!pattern.matches(None))
  }

  test("an array param pattern needs the same length and matches element by element") {
    val pattern = ParamPattern.Arr(List(text("a"), text(".*")))
    assert(pattern.matches(Some(Json.arr("a".asJson, "b".asJson))))
    assert(!pattern.matches(Some(Json.arr("b".asJson, "a".asJson))))
    assert(!pattern.matches(Some(Json.arr("a".asJson))))
    assert(!pattern.matches(Some(Json.arr("a".asJson, "b".asJson, "c".asJson))))
  }

  test("ByteSize reads units as powers of 1024") {
    def bytes(input: String): Long = ByteSize.parse(input).fold(fail(_), _.bytes)
    assertEquals(
      List("0", "12", "7B", "2KB", "256MB", "1GB", " 3 kb ").map(bytes),
      List(0L, 12L, 7L, 2048L, 268435456L, 1073741824L, 3072L)
    )
    List("", "MB", "-1", "1.5MB", "1TB", "99999999999GB").foreach(input => assert(ByteSize.parse(input).isLeft, input))
  }
}
