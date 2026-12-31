// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import java.io.IOException
import java.util.concurrent.TimeoutException
import lobster.circe.given
import org.http4s.EntityEncoder
import org.http4s.MediaType
import org.http4s.Method
import org.http4s.Request
import org.http4s.Status
import org.http4s.Uri
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.headers.`Content-Type`
import org.typelevel.ci.CIString
import org.typelevel.otel4s.metrics.Meter
import scala.concurrent.duration.*

class LobsterServerPullFirstChunkTest extends munit.CatsEffectSuite:

  private val jsonBytesEncoder = EntityEncoder
    .streamEncoder[IO, Chunk[Byte]]
    .withContentType(`Content-Type`(MediaType.application.json))

  private def bytes(s: String): Chunk[Byte] = Chunk.array(s.getBytes("UTF-8"))

  test("HTTP sends a cached prefix, replacement ID and suffix as separate chunks backed by the stored value") {
    val prefix = """{"result":"""" + ("x" * 65536) + "\","
    val suffix = """, "jsonrpc":"2.0"}"""
    val json   = prefix + "\"id\":7" + suffix
    val stored = ("header" + json).getBytes("UTF-8")
    val hit    =
      ResponseStream.Materialized(Chunk.array(stored, 6, json.length), (prefix.length, prefix.length + 6), Some("node"))
    val replay = hit.replay(RequestID.Txt("new"))
    for
      response <- DeferredResponse.ok(replay.encode(Shape.Single))(using jsonBytesEncoder)
      chunks   <- response.body.chunks.compile.toList
    yield
      assertEquals(chunks.map(_.size), List(prefix.length, 10, suffix.length))
      assert(chunks.head.toArraySlice.values eq stored)
      assertEquals(chunks.head.toArraySlice.offset, 6)
      assertEquals(chunks(1), bytes("\"id\":\"new\""))
      assert(chunks.last.toArraySlice.values eq stored)
      assertEquals(chunks.last.toArraySlice.offset, 6 + prefix.length + 6)
  }

  test("pullFirstChunk waits for the first chunk, then streams the tail without prefetching") {
    for
      gate1    <- Deferred[IO, Unit]
      pulled2  <- Deferred[IO, Unit]
      pulled3  <- Deferred[IO, Unit]
      released <- Ref.of[IO, Boolean](false)
      upstream = Stream
        .bracket(IO.unit)(_ => released.set(true))
        .flatMap { _ =>
          Stream.eval(gate1.get.as(bytes("first-"))) ++
            Stream.eval(pulled2.complete(()).as(bytes("second-"))) ++
            Stream.eval(pulled3.complete(()).as(bytes("third")))
        }
      // pullFirstChunk must not complete until gate1 opens
      fiber    <- DeferredResponse.pullFirstChunk(upstream).start
      _        <- IO.sleep(30.millis)
      _        <- assertIO(fiber.join.timeoutTo(20.millis, IO.pure(null)), null)
      _        <- gate1.complete(())
      (out, _) <- fiber.joinWithNever
      // Scope must still be open and neither chunk 2 nor 3 should be prefetched before draining
      _   <- assertIO(released.get, false)
      _   <- assertIO(pulled2.tryGet, None)
      _   <- assertIO(pulled3.tryGet, None)
      all <- out.flatMap(Stream.chunk).through(fs2.text.utf8.decode).compile.string
      _   <- assertEquals(all, "first-second-third").pure[IO]
      _   <- assertIO(pulled2.tryGet.map(_.isDefined), true)
      _   <- assertIO(pulled3.tryGet.map(_.isDefined), true)
      _   <- assertIO(released.get, true)
    yield ()
  }

  test("pullFirstChunk cancels upstream and releases resources if canceled while waiting for first chunk") {
    for
      started  <- Deferred[IO, Unit]
      exitCase <- Deferred[IO, Resource.ExitCase]
      upstream = Stream
        .eval(started.complete(()) *> IO.never[Chunk[Byte]])
        .onFinalizeCase(ec => exitCase.complete(ec).void)
      fiber <- DeferredResponse.pullFirstChunk(upstream).start
      _     <- started.get
      _     <- fiber.cancel
      ec    <- exitCase.get.timeout(1.second)
      _     <- assertEquals(ec, Resource.ExitCase.Canceled).pure[IO]
    yield ()
  }

  test("pullFirstChunk cancels upstream and releases resources if consumer is canceled mid-stream") {
    for
      enteredTail <- Deferred[IO, Unit]
      exitCase    <- Deferred[IO, Resource.ExitCase]
      upstream = (Stream.emit(bytes("one")) ++ Stream.eval(enteredTail.complete(()) *> IO.never[Chunk[Byte]]))
        .onFinalizeCase(ec => exitCase.complete(ec).void)
      (out, _) <- DeferredResponse.pullFirstChunk(upstream)
      fiber    <- out.compile.drain.start
      _        <- enteredTail.get.timeout(1.second)
      _        <- fiber.cancel
      ec       <- exitCase.get.timeout(1.second)
      _        <- assertEquals(ec, Resource.ExitCase.Canceled).pure[IO]
    yield ()
  }

  test("pullFirstChunk release is idempotent across ReleaseScopeKey and body finalization") {
    for
      releaseCount <- Ref.of[IO, Int](0)
      upstream = Stream
        .bracket(IO.unit)(_ => releaseCount.update(_ + 1))
        .flatMap(_ => Stream.emit(bytes("one")) ++ Stream.emit(bytes("two")))
      resp    <- DeferredResponse.ok(upstream)(using jsonBytesEncoder)
      release <- IO.fromOption(resp.attributes.lookup(DeferredResponse.ReleaseScopeKey))(
        new AssertionError("ReleaseScopeKey missing")
      )
      _ <- release(Resource.ExitCase.Canceled)
      _ <- assertIO(releaseCount.get, 1)
      _ <- resp.body.compile.drain
      _ <- assertIO(releaseCount.get, 1)
    yield ()
  }

  test("DeferredResponse.onWriteFailure releases upstream scope without draining body") {
    val err = new IOException("Broken pipe")
    for
      exitCase <- Deferred[IO, Resource.ExitCase]
      upstream = Stream
        .bracketCase(IO.unit)((_, ec) => exitCase.complete(ec).void)
        .flatMap(_ => Stream.emit(bytes("one")) ++ Stream.emit(bytes("two")))
      resp <- DeferredResponse.ok(upstream)(using jsonBytesEncoder)
      _    <- assertIO(exitCase.tryGet, None)
      _    <- DeferredResponse.onWriteFailure(None, resp, err)
      ec   <- exitCase.get.timeout(1.second)
      _    <- assertEquals(ec, Resource.ExitCase.Errored(err)).pure[IO]
    yield ()
  }

  test("pullFirstChunk handles empty stream and releases resources") {
    for
      released <- Ref.of[IO, Boolean](false)
      upstream = Stream.empty.covaryAll[IO, Chunk[Byte]].onFinalize(released.set(true))
      (out, _) <- DeferredResponse.pullFirstChunk(upstream)
      res      <- out.compile.toList
      _        <- assertEquals(res, Nil).pure[IO]
      _        <- assertIO(released.get, true)
    yield ()
  }

  test("pullFirstChunk propagates error before first chunk and after first chunk") {
    val boom = new RuntimeException("boom")
    for
      before <- DeferredResponse.pullFirstChunk(Stream.raiseError[IO](boom)).attempt
      _      <- assertEquals(before.left.map(_.getMessage), Left("boom")).pure[IO]
      after  <- DeferredResponse
        .pullFirstChunk(Stream.emit(bytes("ok")) ++ Stream.raiseError[IO](boom))
        .flatMap { case (s, _) => s.compile.toList.attempt }
      _ <- assertEquals(after.left.map(_.getMessage), Left("boom")).pure[IO]
    yield ()
  }

  test("the upstream header is available before the tail and never changes the JSON body") {
    val start   = """{"jsonrpc":"2.0","id":1,"result":[42"""
    val last    = "]}"
    val request = Request[IO](Method.POST, Uri.unsafeFromString("/"))
      .withEntity(RequestBody.single(Fixtures.someJrpcRequest.copy(id = RequestID.Num(1))))
    List(false, true).traverse_ { enabled =>
      for
        gate <- Deferred[IO, Unit]
        remote = new Remote:
          def healthCheck: Check                     = Check.always
          def apply(req: RPCRequest): ResponseStream =
            val body = Stream.chunk(bytes(start)) ++ Stream.exec(gate.get) ++ Stream.chunk(bytes(last))
            ResponseStream.decode(body, Version.V2, Some("node"))
        routes = LobsterServer.branch(Frontend(remote, None), ParserMode.Strict, exposeUpstreamHeader = enabled)
        resp <- routes.orNotFound.run(request).timeout(3.seconds)
        _    <- gate.complete(())
        body <- resp.bodyText.compile.string
      yield
        assertEquals(resp.headers.get(CIString("X-Lobster-Upstream")).map(_.head.value), Option.when(enabled)("node"))
        assertEquals(body, start + last)
    }
  }

  test("node errors retain the upstream header only for valid endpoint names") {
    val error   = """{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"failed"}}"""
    val request = Request[IO](Method.POST, Uri.unsafeFromString("/"))
      .withEntity(RequestBody.single(Fixtures.someJrpcRequest.copy(id = RequestID.Num(1))))
    List("node" -> Some("node"), "" -> None, "bad\r\nname" -> None).traverse_ { (name, expected) =>
      val remote = new Remote:
        def healthCheck: Check                     = Check.always
        def apply(req: RPCRequest): ResponseStream =
          ResponseStream.decode(Stream.chunk(bytes(error)), Version.V2, Some(name))
      val routes = LobsterServer.branch(Frontend(remote, None), ParserMode.Strict, exposeUpstreamHeader = true)
      for
        resp <- routes.orNotFound.run(request)
        body <- resp.bodyText.compile.string
      yield
        assertEquals(resp.headers.get(CIString("X-Lobster-Upstream")).map(_.head.value), expected)
        assertEquals(body, error)
    }
  }

  test("HTTP branch defers 200 OK for batch requests until the first frame arrives") {
    for
      started  <- Deferred[IO, Unit]
      gate     <- Deferred[IO, Unit]
      canceled <- Deferred[IO, Unit]
      remote = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream
            .eval(started.complete(()) *> gate.get)
            .flatMap { _ =>
              Stream.emits(
                req.body.values.toList.map { wr =>
                  val idStr = wr.id match
                    case RequestID.Num(n) => n.toString
                    case RequestID.Txt(s) => s""""$s""""
                  ResponseFrame
                    .BodyEnd(bytes(s"""{"jsonrpc":"2.0","id":$idStr,"result":"ok"}"""), IDContext(wr.id, 0, 0))
                }
              )
            }
            .onFinalizeCase {
              case Resource.ExitCase.Canceled => canceled.complete(()).void
              case _                          => IO.unit
            }
        override def healthCheck: Check = Check.always

      routes   = LobsterServer.branch(Frontend(remote, None), ParserMode.Strict).orNotFound
      batchReq = Request[IO](method = Method.POST, uri = Uri.unsafeFromString("/"))
        .withEntity(
          RequestBody.multiple(
            NonEmptyList.of(
              Fixtures.someJrpcRequest.copy(id = RequestID.Num(1)),
              Fixtures.someJrpcRequest.copy(id = RequestID.Num(2))
            )
          )
        )

      // 1) Wait until remote is entered, verify no 200 OK (or premature '[') is returned, then cancel.
      fiber <- routes.run(batchReq).start
      _     <- started.get.timeout(5.seconds)
      _     <- assertIO(fiber.join.timeoutTo(50.millis, IO.pure(null)), null)
      _     <- fiber.cancel
      _     <- canceled.get.timeout(5.seconds)

      // 2) Once first frame is ready, 200 OK is returned with the full batch JSON array.
      _    <- gate.complete(())
      resp <- routes.run(batchReq)
      body <- resp.bodyText.compile.string
      _    <- assertEquals(resp.status, Status.Ok).pure[IO]
      _    <- assertEquals(
        body,
        """[{"jsonrpc":"2.0","id":1,"result":"ok"},{"jsonrpc":"2.0","id":2,"result":"ok"}]"""
      ).pure[IO]
    yield ()
  }

  test(
    "EmberServer end-to-end: client timeout before first chunk gets TimeoutException (not empty 200 OK) and releases scope"
  ) {
    for
      started  <- Deferred[IO, Unit]
      gate     <- Deferred[IO, Unit]
      released <- Deferred[IO, Unit]
      remote = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream
            .bracket(started.complete(()))(_ => released.complete(()).void)
            .flatMap { _ =>
              Stream
                .eval(gate.get)
                .as(
                  ResponseFrame
                    .BodyEnd(bytes("""{"jsonrpc":"2.0","id":1,"result":"ok"}"""), IDContext(RequestID.Num(1), 0, 0))
                )
            }
        override def healthCheck: Check = Check.always

      frontends = ResolvedFrontends(
        http = Map(Uri.Path.Root -> Frontend(remote, None)),
        ws = Map.empty
      )
      res =
        for
          server <- LobsterServer.multiEntrypoint(
            host = Host.fromString("127.0.0.1").get,
            port = Port.fromInt(0).get,
            frontends = frontends,
            parserMode = ParserMode.Strict,
            meter = Meter.noop[IO]
          )
          client <- EmberClientBuilder
            .default[IO]
            .withTimeout(500.millis)
            .build
        yield (server, client)

      outcome <- res.use { (server, client) =>
        val req = Request[IO](
          method = Method.POST,
          uri = Uri.unsafeFromString(s"http://127.0.0.1:${server.address.getPort}/")
        ).withEntity(RequestBody.single(Fixtures.someJrpcRequest))

        for
          attempt <- client
            .run(req)
            .use(resp => resp.as[Json].tupleLeft(resp.status))
            .attempt
          _ <- started.get.timeout(5.seconds)
          // Unblock upstream only after the client has timed out and closed the socket.
          _ <- gate.complete(())
          _ <- released.get.timeout(5.seconds)
        yield attempt
      }
      _ <- assert(outcome.isLeft, s"expected TimeoutException, got $outcome").pure[IO]
      _ <- assert(
        outcome.left.exists(_.isInstanceOf[TimeoutException]),
        s"expected TimeoutException, got $outcome"
      ).pure[IO]
    yield ()
  }
