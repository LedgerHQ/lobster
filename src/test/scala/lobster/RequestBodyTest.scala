// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.NonEmptyList
import munit.FunSuite

class RequestBodyTest extends FunSuite {
  test("prepend adds a WireRequest to the beginning of values and sets shape to Multiple") {
    val req1    = WireRequest(RequestID.Txt("id1"), RpcMethod("method1"), None)
    val req2    = WireRequest(RequestID.Txt("id2"), RpcMethod("method2"), None)
    val body    = RequestBody.single(req2)
    val newBody = body.prepend(req1)
    assertEquals(newBody.shape, Shape.Multiple)
    assertEquals(newBody.values.head, req1)
    assertEquals(newBody.values.tail.head, req2)
  }

  test("prepend works with Multiple shape") {
    val req1    = WireRequest(RequestID.Txt("id1"), RpcMethod("method1"), None)
    val req2    = WireRequest(RequestID.Txt("id2"), RpcMethod("method2"), None)
    val req3    = WireRequest(RequestID.Txt("id3"), RpcMethod("method3"), None)
    val body    = RequestBody.multiple(NonEmptyList.of(req2, req3))
    val newBody = body.prepend(req1)
    assertEquals(newBody.shape, Shape.Multiple)
    assertEquals(newBody.values.head, req1)
    assertEquals(newBody.values.tail, List(req2, req3))
  }

  test("WireBody.Raw delegates RequestBody fields and WireBody.map invalidates raw bytes") {
    val req    = WireRequest(RequestID.Num(1), RpcMethod("eth_blockNumber"), None)
    val parsed = RequestBody.single(req)
    val bytes  = scodec.bits.ByteVector.encodeUtf8("""{"id":1}""").toOption.get
    val raw    = WireBody.Raw(parsed, bytes)
    val built  = WireBody.Built(parsed)

    assertEquals(raw.parsed, built.parsed)
    assertEquals(raw.fingerprint, built.fingerprint)
    assertEquals(raw.shape, parsed.shape)
    assertEquals(raw.values, parsed.values)
    assertEquals(raw.toList, parsed.toList)

    val mapped = raw.map(b => b.copy(values = b.values.map(_.copy(method = RpcMethod("eth_chainId")))))
    assertEquals(mapped, WireBody.Built(RequestBody.single(req.copy(method = RpcMethod("eth_chainId")))))
  }
}
