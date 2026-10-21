// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import java.nio.charset.StandardCharsets.UTF_8

class WsInboundTest extends munit.FunSuite {

  private def classify(fragments: String*): (WsInbound, Int) =
    WsInbound.classify(fragments.toList.map(_.getBytes(UTF_8)))

  test("a notification is known at its method, before its params") {
    val (kind, read) = classify(
      """{"jsonrpc":"2.0","method":"blockNotification","params":{"result":{"value":""",
      """{"block":{"transactions":[1,2,3]}}},"subscription":14}}"""
    )
    assertEquals(kind, WsInbound.Notification)
    assertEquals(read, 1)
  }

  test("a method member cut between two fragments is read") {
    val (kind, read) = classify("""{"jsonrpc":"2.0","me""", """thod":"eth_subscription","params":{}}""")
    assertEquals(kind, WsInbound.Notification)
    assertEquals(read, 2)
  }

  test("a response is known at its id and outcome, before the end of its result") {
    val (kind, read) = classify("""{"jsonrpc":"2.0","id":7,"result":{"transactions":[""", """1,2,3]}}""")
    assertEquals(kind, WsInbound.Response(RequestID.Num(7)))
    assertEquals(read, 1)
  }

  test("a response whose id follows its result (Solana) is known at the id") {
    val (kind, read) = classify("""{"jsonrpc":"2.0","result":[1,""", """2,3],"id":"abc"}""")
    assertEquals(kind, WsInbound.Response(RequestID.Txt("abc")))
    assertEquals(read, 2)
  }

  test("an error response and a response without outcome are responses") {
    assertEquals(classify("""{"id":1,"error":{"code":-1,"message":"x"}}""")._1, WsInbound.Response(RequestID.Num(1)))
    assertEquals(classify("""{"jsonrpc":"2.0","id":4}""")._1, WsInbound.Response(RequestID.Num(4)))
  }

  test("an id before a method is not taken for a response") {
    assertEquals(classify("""{"jsonrpc":"2.0","id":5,"method":"ping"}""")._1, WsInbound.Notification)
  }

  test("malformed messages are invalid") {
    assert(classify("""[{"id":1}]""")._1.isInstanceOf[WsInbound.Invalid])
    assert(classify("""{"id":1,"result":""")._1.isInstanceOf[WsInbound.Invalid])
    assert(classify("""{"jsonrpc":"2.0"}""")._1.isInstanceOf[WsInbound.Invalid])
    assert(classify("""{"id":}""")._1.isInstanceOf[WsInbound.Invalid])
  }
}
