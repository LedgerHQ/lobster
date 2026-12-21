// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Ref
import fs2.Stream

class MethodFilterTest extends munit.CatsEffectSuite {

  // A node that answers every request, and keeps the methods it receives.
  private def node(received: Ref[IO, List[String]]): Remote = new Remote:
    def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
      Stream.exec(received.update(_ ++ req.body.toList.map(_.method.value))) ++
        Fixtures.RemoteMock(1, healthy = true)(req)
    def healthCheck: Check = Check.always

  private def body(methods: String*): RequestBody =
    val wires = methods.toList.zipWithIndex.map((m, i) => Fixtures.mkJrpcRequest(m, id = i + 1))
    if wires.sizeIs == 1 then RequestBody.single(wires.head)
    else RequestBody.multiple(NonEmptyList.fromListUnsafe(wires))

  private def refused(frames: List[ResponseFrame]): List[RequestID] =
    frames.collect {
      case ResponseFrame.ErrorBodyEnd(
            _,
            ctx: IDContext.Found,
            ErrorContext(ErrorSource.Policy, Some(JrpcErrors.MethodNotFound), _)
          ) =>
        ctx.value
    }

  private def answered(frames: List[ResponseFrame]): List[RequestID] =
    frames.collect { case ResponseFrame.BodyEnd(_, ctx: IDContext.Found, _) => ctx.value }

  private def run(mode: MethodFilterMode, patterns: List[String], methods: String*) =
    for
      received <- IO.ref(List.empty[String])
      frames <- MethodFilter(node(received), mode, patterns)(RPCRequest(WireBody.Built(body(methods*)))).compile.toList
      sent   <- received.get
    yield (frames, sent)

  test("Deny mode refuses the matching methods and sends the others to the node") {
    run(MethodFilterMode.Deny, List("debug_.*", "admin_.*"), "eth_call", "debug_traceCall", "admin_peers").map {
      (frames, sent) =>
        assertEquals(refused(frames), List(RequestID.Num(2), RequestID.Num(3)))
        assertEquals(answered(frames), List(RequestID.Num(1)))
        assertEquals(sent, List("eth_call"))
    }
  }

  test("Allow mode sends only the matching methods to the node") {
    run(MethodFilterMode.Allow, List("eth_.*", "net_version"), "eth_call", "net_version", "debug_traceCall").map {
      (frames, sent) =>
        assertEquals(refused(frames), List(RequestID.Num(3)))
        assertEquals(answered(frames).toSet, Set(RequestID.Num(1), RequestID.Num(2)))
        assertEquals(sent.toSet, Set("eth_call", "net_version"))
    }
  }

  test("a pattern matches the whole method name") {
    run(MethodFilterMode.Allow, List("eth_call"), "eth_call", "eth_callMany", "xeth_call").map { (frames, sent) =>
      assertEquals(refused(frames), List(RequestID.Num(2), RequestID.Num(3)))
      assertEquals(sent, List("eth_call"))
    }
  }

  test("a request with only refused methods does not reach the node") {
    run(MethodFilterMode.Deny, List("debug_.*"), "debug_traceCall").map { (frames, sent) =>
      assertEquals(refused(frames), List(RequestID.Num(1)))
      assertEquals(sent, Nil)
    }
  }

  test("refusals come before the node answers, so each response object stays whole") {
    run(MethodFilterMode.Deny, List("debug_.*"), "eth_call", "debug_traceCall").map { (frames, _) =>
      assert(frames.head.isError, frames)
    }
  }

  test("an empty Allow list refuses everything, an empty Deny list lets everything through") {
    for
      (allowAll, sentAllow) <- run(MethodFilterMode.Allow, Nil, "eth_call")
      (denyNone, sentDeny)  <- run(MethodFilterMode.Deny, Nil, "eth_call")
    yield
      assertEquals(refused(allowAll), List(RequestID.Num(1)))
      assertEquals(sentAllow, Nil)
      assertEquals(answered(denyNone), List(RequestID.Num(1)))
      assertEquals(sentDeny, List("eth_call"))
  }

  test("each pattern is matched alone: a backreference keeps its own group numbers") {
    run(MethodFilterMode.Deny, List("(eth)_.*", "(debug)_\\1"), "debug_debug", "eth_call").map { (frames, sent) =>
      assertEquals(refused(frames), List(RequestID.Num(1), RequestID.Num(2)))
      assertEquals(sent, Nil)
    }
  }

  test("two patterns can use the same named group") {
    run(MethodFilterMode.Deny, List("(?<ns>debug)_.*", "(?<ns>admin)_.*"), "debug_traceCall", "admin_peers", "eth_call")
      .map { (frames, sent) =>
        assertEquals(refused(frames), List(RequestID.Num(1), RequestID.Num(2)))
        assertEquals(sent, List("eth_call"))
      }
  }
}
