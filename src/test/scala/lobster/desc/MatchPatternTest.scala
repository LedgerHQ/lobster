// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import io.circe.Json
import io.circe.syntax.*

class MatchPatternTest extends munit.FunSuite {

  private def matches(pattern: String, value: String): Boolean =
    MatchPattern.parse(pattern).fold(fail(_), _.matches(value))

  private val cases = List(
    ("*", "eth_call", true),
    ("*", "", true),
    ("eth_call", "eth_call", true),
    ("eth_call", "eth_callMany", false),
    ("eth_*", "eth_call", true),
    ("eth_*", "net_version", false),
    ("*Block*", "eth_getBlockByHash", true),
    ("eth_*By*", "eth_getBlockByHash", true),
    ("eth_*By*Hash", "eth_getBlockByHash", true),
    ("ab*ba", "aba", false),
    ("a*b*b", "ab", false),
    ("a*b*b", "abb", true),
    ("*bc*c", "abc", false),
    ("a|b", "b", true),
    ("a | b", "c", false),
    ("a* & *b", "acb", true),
    ("a* & *b", "ac", false),
    ("!a", "b", true),
    ("!a", "a", false),
    ("a | b & c", "a", true), // `&` binds tighter than `|`
    ("(a | b) & c", "a", false),
    ("!(a | b)", "b", false),
    ("* & !(eth_getLogs | debug_*)", "eth_call", true),
    ("* & !(eth_getLogs | debug_*)", "debug_traceCall", false),
    ("<empty>", "", true),
    ("<empty>", "x", false),
    (">=0x10", "0x10", true),
    (">=0x10", "0xf", false),
    (">16", "0x11", true),
    (">0x10", "0x10", false),
    ("<0x10", "0xf", true),
    ("<0x10", "0x10", false),
    ("<=0x10", "0x10", true),
    ("<=0x10", "0x11", false),
    ("=0x10", "0x010", true),
    ("=0x10", "0x11", false),
    (">0x10", "17", false),
    (">0x10", "latest", false),
    (">=0x10 & <0x20", "0x1f", true),
    (">=0x10 & <0x20", "0x20", false)
  )

  cases.foreach { (pattern, value, expected) =>
    test(s"'$pattern' ${if expected then "matches" else "does not match"} '$value'") {
      assertEquals(matches(pattern, value), expected)
    }
  }

  List("", "| a", "a &", "(a", "a)", "a && b", "a ! b", "a b", "!", "()", ">0xZZ", ">").foreach { pattern =>
    test(s"'$pattern' is rejected") {
      assert(MatchPattern.parse(pattern).left.exists(_.contains(s"'$pattern'")))
    }
  }

  private def text(pattern: String): ParamPattern =
    ParamPattern.Text(MatchPattern.parse(pattern).fold(fail(_), identity))

  test("a text param pattern reads strings, numbers and booleans, and sees a missing or null param as empty") {
    assert(text("latest").matches(Some("latest".asJson)))
    assert(text("1*").matches(Some(12.asJson)))
    assert(text("true").matches(Some(true.asJson)))
    assert(text("<empty>").matches(None))
    assert(text("<empty>").matches(Some(Json.Null)))
    assert(!text("<empty>").matches(Some("x".asJson)))
    assert(ParamPattern.Literal("true").matches(Some(true.asJson)))
    assert(!ParamPattern.Literal("true").matches(Some(false.asJson)))
  }

  test("an object param pattern needs all its keys and ignores the others") {
    val pattern = ParamPattern.Obj(Map("to" -> text("0xa*"), "data" -> text("*")))
    assert(pattern.matches(Some(Json.obj("to" := "0xab", "data" := "0x", "from" := "0x1"))))
    assert(!pattern.matches(Some(Json.obj("to" := "0xab"))))
    assert(!pattern.matches(Some(Json.obj("to" := "0xb", "data" := "0x"))))
    assert(!pattern.matches(Some("0xab".asJson)))
    assert(!pattern.matches(None))
  }

  test("an array param pattern needs the same length and matches element by element") {
    val pattern = ParamPattern.Arr(List(text("a"), text("*")))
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
