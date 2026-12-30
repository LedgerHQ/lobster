// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import scala.compiletime.testing.typeChecks

class ResponseStreamAccessTest extends munit.FunSuite:
  test("remotes can compose responses but cannot inspect or inject frames") {
    assert(typeChecks("(r: lobster.Remote, req: lobster.RPCRequest) => r(req).collectSuccessful(1024L)"))
    assert(!typeChecks("(r: lobster.Remote, req: lobster.RPCRequest) => r(req).mapAccumulate(0)((n, f) => (n+1, f))"))
    assert(!typeChecks("(s: lobster.ResponseStream) => s.pull.uncons"))
    assert(!typeChecks("(s: lobster.ResponseStream) => s.flatMap(_ => s)"))
    assert(!typeChecks("(s: lobster.ResponseStream) => s.evalMap(f => cats.effect.IO.pure(f))"))
    assert(!typeChecks("(f: lobster.ResponseFrame.ErrorBodyEnd) => lobster.ResponseStream.errors(List(f))"))
    assert(!typeChecks("import lobster.*; cats.effect.IO.unit.respond(_ => fs2.Stream.empty)"))
    assert(typeChecks("import lobster.*; cats.effect.IO.unit.respond(_ => ResponseStream.empty)"))
    assert(
      !typeChecks(
        "(s: lobster.ResponseStream) => s.through(identity[fs2.Stream[cats.effect.IO, lobster.ResponseFrame]])"
      )
    )
    assert(!typeChecks("(s: lobster.ResponseStream) => lobster.response.ResponseStream.raw(s)"))
    assert(!typeChecks("lobster.response.ResponseStream.Phase.Idle"))
    assert(
      !typeChecks("import lobster.*; ResponseStream.perObject[Int, Int](ResponseStream.empty, 0)((n, _) => (n, None))")
    )
    assert(!typeChecks("lobster.response.ResponseStream.wrap(fs2.Stream.empty)"))
    assert(!typeChecks("summon[lobster.ResponseStream <:< fs2.Stream[cats.effect.IO, lobster.ResponseFrame]]"))
  }

  test("cache targets expose IDs without granting access to frame channels") {
    assert(typeChecks("(t: lobster.response.FlightRouter.Target) => t.id"))
    assert(!typeChecks("(t: lobster.response.FlightRouter.Target) => t.writer"))
    assert(!typeChecks("lobster.response.FlightRouter.Event"))
  }

  test("remotes can replay a collected response without access to frames or the ID rewrite pipe") {
    assert(typeChecks("(hit: lobster.response.ResponseStream.Collected, id: lobster.RequestID) => hit.replay(id)"))
    assert(!typeChecks("(hit: lobster.response.ResponseStream.Collected) => hit.frames"))
    assert(!typeChecks("(id: lobster.RequestID) => lobster.ResponseFrame.rewriteId[cats.effect.IO](id, id)"))
    assert(!typeChecks("(id: lobster.RequestID) => lobster.response.rewriteId[cats.effect.IO](id, id)"))
  }
