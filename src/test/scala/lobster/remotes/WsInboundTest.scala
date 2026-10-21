// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import java.nio.charset.StandardCharsets.UTF_8

class WsInboundTest extends munit.FunSuite {

  private def classify(s: String): (Array[Byte], WsInbound) =
    val bytes = s.getBytes(UTF_8)
    (bytes, WsInbound.classify(bytes))

  private def slice(bytes: Array[Byte], from: Int, to: Int): String = new String(bytes.slice(from, to), UTF_8)

  test("a success response gives the id, the object bounds and the id member range") {
    val (bytes, out) = classify("""{"jsonrpc":"2.0","id":7,"result":{"a":[1,{"id":9}]}}""")
    out match
      case r: WsInbound.Response =>
        assertEquals(r.id, RequestID.Num(7))
        assert(r.success)
        assertEquals(slice(bytes, r.idFrom, r.idTo), """"id":7""")
        assertEquals((r.start, r.end), (0, bytes.length))
      case other => fail(s"expected a response, got $other")
  }

  test("a string id after a large result is read, and blanks around the object are excluded") {
    val (bytes, out) = classify(""" {"result":"é-0x1","id":"abc"} """ + "\n")
    out match
      case r: WsInbound.Response =>
        assertEquals(r.id, RequestID.Txt("abc"))
        assertEquals(slice(bytes, r.idFrom, r.idTo), """"id":"abc"""")
        assertEquals(slice(bytes, r.start, r.end), """{"result":"é-0x1","id":"abc"}""")
      case other => fail(s"expected a response, got $other")
  }

  test("error and null result are not successes") {
    assert(classify("""{"id":1,"error":{"code":-1,"message":"x"}}""")._2 match
      case r: WsInbound.Response => !r.success
      case _                     => false)
    assert(classify("""{"id":1,"result":null}""")._2 match
      case r: WsInbound.Response => !r.success
      case _                     => false)
  }

  test("a frame with a top-level method is a notification") {
    val frame = """{"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":{"id":1}}}"""
    assertEquals(classify(frame)._2, WsInbound.Notification)
  }

  test("malformed frames are invalid") {
    assert(classify("""[{"id":1}]""")._2.isInstanceOf[WsInbound.Invalid])
    assert(classify("""{"id":1,"result":""")._2.isInstanceOf[WsInbound.Invalid])
    assert(classify("""{"id":1}""")._2.isInstanceOf[WsInbound.Invalid])
    assert(classify("")._2.isInstanceOf[WsInbound.Invalid])
  }

  test("success frames split as Header + BodyEnd with an object-relative id range") {
    val (bytes, out) = classify("""  {"id":3,"result":"0x1"}""")
    val r            = out.asInstanceOf[WsInbound.Response]
    WsInbound.frames(bytes, r, None) match
      case List(ResponseFrame.Header(h), ResponseFrame.BodyEnd(e, Some(ctx), None)) =>
        val obj = (h ++ e).toArray
        assertEquals(new String(obj, UTF_8), """{"id":3,"result":"0x1"}""")
        assertEquals(slice(obj, ctx.from, ctx.to), """"id":3""")
      case other => fail(s"unexpected frames $other")
  }
}
