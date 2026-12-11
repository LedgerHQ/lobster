// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import java.nio.charset.StandardCharsets.UTF_8
import lobster.*
import lobster.Fixtures.*
import lobster.desc.RemoteDesc
import scala.concurrent.duration.*

class CoalesceTest extends munit.CatsEffectSuite:

  private def okFrames(id: RequestID, result: String = "\"0x42\""): Stream[IO, ResponseFrame] =
    val idJson = id match
      case RequestID.Num(v) => s""""id":$v"""
      case RequestID.Txt(v) => s""""id":"$v""""
    val json = s"""{"jsonrpc":"2.0",$idJson,"result":$result}"""
    Stream
      .chunk(Chunk.array(json.getBytes(UTF_8)))
      .covary[IO]
      .through(streams.decode)

  private def collectBody(stream: Stream[IO, ResponseFrame], shape: Shape = Shape.Single): IO[String] =
    stream
      .through(streams.encode(shape))
      .compile
      .toList
      .map(chunks => new String(Chunk.concat(chunks).toArray, UTF_8))

  private def rpcReq(id: RequestID, method: String, params: Option[Json] = None): RPCRequest =
    RPCRequest(WireBody.Built(RequestBody.single(WireRequest(id, RpcMethod(method), params))))

  test("concurrent identical requests share a single upstream call and preserve each caller's id") {
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val id = req.body.values.head.id
          Stream.eval(calls.update(_ + 1) *> started.complete(()) *> release.get) >> okFrames(id, "123")
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      f1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getSlot"))).start
      _        <- started.get
      f2       <- collectBody(coalesce(rpcReq(RequestID.Num(2), "getSlot"))).start
      f3       <- collectBody(coalesce(rpcReq(RequestID.Txt("req-3"), "getSlot"))).start
      _        <- IO.sleep(20.millis)
      _        <- release.complete(())
      r1       <- f1.joinWithNever
      r2       <- f2.joinWithNever
      r3       <- f3.joinWithNever
      count    <- calls.get
    yield
      assertEquals(count, 1)
      assertEquals(r1, """{"jsonrpc":"2.0","id":1,"result":123}""")
      assertEquals(r2, """{"jsonrpc":"2.0","id":2,"result":123}""")
      assertEquals(r3, """{"jsonrpc":"2.0","id":"req-3","result":123}""")
  }

  test("sequential identical requests are not cached") {
    for
      calls <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val id = req.body.values.head.id
          Stream.eval(calls.updateAndGet(_ + 1)).flatMap(n => okFrames(id, n.toString))
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      r1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getSlot")))
      r2       <- collectBody(coalesce(rpcReq(RequestID.Num(2), "getSlot")))
      count    <- calls.get
    yield
      assertEquals(count, 2)
      assertEquals(r1, """{"jsonrpc":"2.0","id":1,"result":1}""")
      assertEquals(r2, """{"jsonrpc":"2.0","id":2,"result":2}""")
  }

  test("distinct methods or params are not coalesced") {
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val wr = req.body.values.head
          Stream.eval(calls.update(_ + 1) *> started.complete(()) *> release.get) >>
            okFrames(wr.id, s""""${wr.method.value}"""")
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      f1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getSlot", Some(Json.arr(1.asJson))))).start
      _        <- started.get
      f2       <- collectBody(coalesce(rpcReq(RequestID.Num(2), "getSlot", Some(Json.arr(2.asJson))))).start
      f3       <- collectBody(coalesce(rpcReq(RequestID.Num(3), "getBlockHeight"))).start
      _        <- IO.sleep(20.millis)
      _        <- release.complete(())
      _        <- f1.joinWithNever
      _        <- f2.joinWithNever
      _        <- f3.joinWithNever
      count    <- calls.get
    yield assertEquals(count, 3)
  }

  test("leader cancellation wakes followers cleanly and lets them execute inner") {
    for
      started <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val id = req.body.values.head.id
          Stream.eval(calls.getAndUpdate(_ + 1)).flatMap {
            case 0 => Stream.eval(started.complete(()) *> IO.never[Unit]) >> okFrames(id)
            case _ => okFrames(id, "\"from-fallback\"")
          }
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      f1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getSlot"))).start
      _        <- started.get
      f2       <- collectBody(coalesce(rpcReq(RequestID.Num(2), "getSlot"))).start
      _        <- IO.sleep(20.millis)
      _        <- f1.cancel
      r2       <- f2.joinWithNever
      count    <- calls.get
    yield
      assertEquals(count, 2)
      assertEquals(r2, """{"jsonrpc":"2.0","id":2,"result":"from-fallback"}""")
  }

  test("streams multi-chunk EVM (id-first) and Solana (id-last) responses to followers without full buffering") {
    val payload = "a" * 4096
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val wr    = req.body.values.head
          val json  = s"""{"jsonrpc":"2.0","id":${wr.id.show},"result":"$payload"}"""
          val bytes = json.getBytes(UTF_8)
          Stream.eval(calls.update(_ + 1) *> started.complete(()) *> release.get) >>
            Stream.emits(bytes.grouped(512).map(Chunk.array).toVector).flatMap(Stream.chunk).through(streams.decode)
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      e1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "evm"))).start
      _        <- started.get
      e2       <- collectBody(coalesce(rpcReq(RequestID.Txt("evm-2"), "evm"))).start
      _        <- IO.sleep(20.millis)
      _        <- release.complete(())
      r1       <- e1.joinWithNever
      r2       <- e2.joinWithNever

      started2 <- Deferred[IO, Unit]
      release2 <- Deferred[IO, Unit]
      inner2 = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val wr    = req.body.values.head
          val json  = s"""{"jsonrpc":"2.0","result":"$payload","id":${wr.id.show}}"""
          val bytes = json.getBytes(UTF_8)
          Stream.eval(calls.update(_ + 1) *> started2.complete(()) *> release2.get) >>
            Stream.emits(bytes.grouped(512).map(Chunk.array).toVector).flatMap(Stream.chunk).through(streams.decode)
        override def healthCheck: Check = Check.always

      coalesce2 <- Coalesce.make(inner2, "test-sol")
      s1        <- collectBody(coalesce2(rpcReq(RequestID.Num(10), "sol"))).start
      _         <- started2.get
      s2        <- collectBody(coalesce2(rpcReq(RequestID.Txt("sol-20"), "sol"))).start
      _         <- IO.sleep(20.millis)
      _         <- release2.complete(())
      sr1       <- s1.joinWithNever
      sr2       <- s2.joinWithNever
      count     <- calls.get
    yield
      assertEquals(count, 2)
      assertEquals(r1, s"""{"jsonrpc":"2.0","id":1,"result":"$payload"}""")
      assertEquals(r2, s"""{"jsonrpc":"2.0","id":"evm-2","result":"$payload"}""")
      assertEquals(sr1, s"""{"jsonrpc":"2.0","result":"$payload","id":10}""")
      assertEquals(sr2, s"""{"jsonrpc":"2.0","result":"$payload","id":"sol-20"}""")
  }

  test("RPC error responses are not shared; followers fall back to inner") {
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val id = req.body.values.head.id
          Stream.eval(calls.getAndUpdate(_ + 1)).flatMap {
            case 0 =>
              val errJson = s"""{"jsonrpc":"2.0","id":${id.show},"error":{"code":-32000,"message":"boom"}}"""
              Stream.eval(started.complete(()) *> release.get) >>
                Stream.chunk(Chunk.array(errJson.getBytes(UTF_8))).covary[IO].through(streams.decode)
            case _ =>
              okFrames(id, "\"recovered\"")
          }
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      f1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getSlot"))).start
      _        <- started.get
      f2       <- collectBody(coalesce(rpcReq(RequestID.Num(2), "getSlot"))).start
      _        <- IO.sleep(20.millis)
      _        <- release.complete(())
      r1       <- f1.joinWithNever
      r2       <- f2.joinWithNever
      count    <- calls.get
    yield
      assertEquals(count, 2)
      assert(r1.contains("boom"))
      assertEquals(r2, """{"jsonrpc":"2.0","id":2,"result":"recovered"}""")
  }

  test("intra-batch duplicate items coalesce into a single upstream call") {
    for
      calls         <- Ref.of[IO, Int](0)
      upstreamItems <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(calls.update(_ + 1) *> upstreamItems.update(_ + req.body.toList.size)) >>
            Stream.emits(req.body.toList).flatMap(wr => okFrames(wr.id, "1"))
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      batch = RPCRequest(
        WireBody.Built(
          RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("getSlot", id = 1), mkJrpcRequest("getSlot", id = 2)))
        )
      )
      out   <- collectBody(coalesce(batch), Shape.Multiple)
      count <- calls.get
      items <- upstreamItems.get
    yield
      assertEquals(count, 1)
      assertEquals(items, 1)
      val arr = io.circe.parser.parse(out).toOption.flatMap(_.asArray).get
      assertEquals(arr.size, 2)
      assertEquals(arr.map(_.hcursor.get[Int]("id").toOption.get).toSet, Set(1, 2))
      assert(arr.forall(_.hcursor.get[Int]("result") == Right(1)))
  }

  test("cross-batch coalescing (Solana id-last multi-chunk) shares overlapping items without splitting leader batch") {
    val payload = "s" * 2048
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      batches <- Ref.of[IO, List[List[String]]](Nil)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val methods = req.body.toList.map(_.method.value)
          val wait    =
            if methods.size > 1 then started.complete(()) *> release.get
            else IO.unit
          Stream.eval(batches.update(_ :+ methods) *> wait) >> {
            val objs = req.body.toList.map { wr =>
              s"""{"jsonrpc":"2.0","result":"${wr.method.value}:$payload","id":${wr.id.show}}"""
            }
            val raw = if objs.size == 1 then objs.head else objs.mkString("[", ",", "]")
            Stream
              .emits(raw.getBytes(UTF_8).grouped(256).map(Chunk.array).toVector)
              .flatMap(Stream.chunk)
              .through(streams.decode)
          }
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test-sol-batch")
      batch1 = RPCRequest(
        WireBody.Built(
          RequestBody.multiple(
            NonEmptyList.of(
              mkJrpcRequest("mA", id = 1),
              mkJrpcRequest("mB", id = 2),
              mkJrpcRequest("mC", id = 3)
            )
          )
        )
      )
      batch2 = RPCRequest(
        WireBody.Built(
          RequestBody.multiple(
            NonEmptyList.of(
              mkJrpcRequest("mA", id = 10),
              mkJrpcRequest("mD", id = 20)
            )
          )
        )
      )
      f1          <- collectBody(coalesce(batch1), Shape.Multiple).start
      _           <- started.get
      f2          <- collectBody(coalesce(batch2), Shape.Multiple).start
      fSingle     <- collectBody(coalesce(rpcReq(RequestID.Txt("single-b"), "mB")), Shape.Single).start
      _           <- IO.sleep(30.millis)
      _           <- release.complete(())
      r1          <- f1.joinWithNever
      r2          <- f2.joinWithNever
      rSingle     <- fSingle.joinWithNever
      sentBatches <- batches.get
    yield
      // Batch 1 stayed intact as [mA, mB, mC]; Batch 2 sent only [mD]; single mB joined Batch 1 (0 calls).
      assertEquals(sentBatches, List(List("mA", "mB", "mC"), List("mD")))
      val arr1 = io.circe.parser.parse(r1).toOption.flatMap(_.asArray).get
      val by1  =
        arr1.map(j => j.hcursor.get[Int]("id").toOption.get -> j.hcursor.get[String]("result").toOption.get).toMap
      assertEquals(by1, Map(1 -> s"mA:$payload", 2 -> s"mB:$payload", 3 -> s"mC:$payload"))
      val arr2 = io.circe.parser.parse(r2).toOption.flatMap(_.asArray).get
      val by2  =
        arr2.map(j => j.hcursor.get[Int]("id").toOption.get -> j.hcursor.get[String]("result").toOption.get).toMap
      assertEquals(by2, Map(10 -> s"mA:$payload", 20 -> s"mD:$payload"))
      val jSingle = io.circe.parser.parse(rSingle).toOption.get
      assertEquals(jSingle.hcursor.get[String]("id"), Right("single-b"))
      assertEquals(jSingle.hcursor.get[String]("result"), Right(s"mB:$payload"))
  }

  test("duplicate batch items joining a >64-frame streaming leader fall back cleanly on semaphore contention") {
    val payload = "x" * (80 * 128) // > 64 chunks when split in 128-byte chunks
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val wr    = req.body.values.head
          val json  = s"""{"jsonrpc":"2.0","id":${wr.id.show},"result":"$payload"}"""
          val bytes = json.getBytes(UTF_8)
          Stream.eval(calls.getAndUpdate(_ + 1)).flatMap { n =>
            val gate = if n == 0 then Stream.exec(started.complete(()) *> release.get) else Stream.empty
            gate ++ Stream
              .emits(bytes.grouped(128).map(Chunk.array).toVector)
              .flatMap(Stream.chunk)
              .through(streams.decode)
          }
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test-overflow")
      fLeader  <- collectBody(coalesce(rpcReq(RequestID.Num(1), "big")), Shape.Single).start
      _        <- started.get
      batch = RPCRequest(
        WireBody.Built(
          RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("big", id = 10), mkJrpcRequest("big", id = 11)))
        )
      )
      fBatch  <- collectBody(coalesce(batch), Shape.Multiple).start
      _       <- IO.sleep(30.millis)
      _       <- release.complete(())
      rLeader <- fLeader.joinWithNever
      rBatch  <- fBatch.joinWithNever
    yield
      val jLeader = io.circe.parser.parse(rLeader).toOption.get
      assertEquals(jLeader.hcursor.get[Int]("id"), Right(1))
      assertEquals(jLeader.hcursor.get[String]("result"), Right(payload))
      val arr =
        io.circe.parser.parse(rBatch).fold(e => fail(s"invalid rBatch ($e): ${rBatch.take(200)}"), _.asArray.get)
      assertEquals(arr.size, 2, s"rBatch len=${rBatch.length}, ids=${arr.map(_.hcursor.downField("id").focus)}")
      assertEquals(arr.map(_.hcursor.get[Int]("id").toOption.get).toSet, Set(10, 11))
      assert(arr.forall(_.hcursor.get[String]("result") == Right(payload)))
  }

  test("oversized Solana batch object exceeds batchObjectMaxBytes and falls back cleanly for followers") {
    val bigPayload = "z" * 4096
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(calls.getAndUpdate(_ + 1)).flatMap { n =>
            val gate = if n == 0 then Stream.exec(started.complete(()) *> release.get) else Stream.empty
            val objs = req.body.toList.map { wr =>
              s"""{"jsonrpc":"2.0","result":"$bigPayload","id":${wr.id.show}}"""
            }
            val raw = if objs.size == 1 then objs.head else objs.mkString("[", ",", "]")
            gate ++ Stream
              .emits(raw.getBytes(UTF_8).grouped(256).map(Chunk.array).toVector)
              .flatMap(Stream.chunk)
              .through(streams.decode)
          }
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test-cap", batchObjectMaxBytes = 1024)
      batch = RPCRequest(
        WireBody.Built(
          RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("bigA", id = 1), mkJrpcRequest("bigB", id = 2)))
        )
      )
      fBatch    <- collectBody(coalesce(batch), Shape.Multiple).start
      _         <- started.get
      fFollower <- collectBody(coalesce(rpcReq(RequestID.Num(99), "bigA")), Shape.Single).start
      _         <- IO.sleep(30.millis)
      _         <- release.complete(())
      rBatch    <- fBatch.joinWithNever
      rFollower <- fFollower.joinWithNever
      count     <- calls.get
    yield
      assertEquals(count, 2) // follower fell back to inner cleanly
      val arr =
        io.circe.parser.parse(rBatch).fold(e => fail(s"invalid rBatch ($e): ${rBatch.take(200)}"), _.asArray.get)
      assertEquals(arr.size, 2)
      val jF =
        io.circe.parser.parse(rFollower).fold(e => fail(s"invalid rFollower ($e): ${rFollower.take(200)}"), identity)
      assertEquals(jF.hcursor.get[Int]("id"), Right(99))
      assertEquals(jF.hcursor.get[String]("result"), Right(bigPayload))
  }

  test("intra-batch duplicate multi-chunk id-first items never deadlock on the batch semaphore") {
    val payload = "d" * 16384
    for
      calls <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val objs = req.body.toList.map { wr =>
            if wr.method.value == "big" then s"""{"jsonrpc":"2.0","id":${wr.id.show},"result":"$payload"}"""
            else s"""{"jsonrpc":"2.0","id":${wr.id.show},"result":"small"}"""
          }
          val raw = if objs.size == 1 then objs.head else objs.mkString("[", ",", "]")
          Stream.exec(calls.update(_ + 1)) ++
            Stream
              .emits(raw.getBytes(UTF_8).grouped(256).map(Chunk.array).toVector)
              .flatMap(Stream.chunk)
              .through(streams.decode)
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test-no-deadlock")
      batch = RPCRequest(
        WireBody.Built(
          RequestBody.multiple(
            NonEmptyList.of(
              mkJrpcRequest("small", id = 1),
              mkJrpcRequest("big", id = 2),
              mkJrpcRequest("big", id = 3),
              mkJrpcRequest("big", id = 4)
            )
          )
        )
      )
      out   <- collectBody(coalesce(batch), Shape.Multiple)
      count <- calls.get
    yield
      assertEquals(count, 1)
      val arr = io.circe.parser.parse(out).fold(e => fail(s"invalid out ($e)"), _.asArray.get)
      assertEquals(arr.size, 4)
      val byId =
        arr.map(j => j.hcursor.get[Int]("id").toOption.get -> j.hcursor.get[String]("result").toOption.get).toMap
      assertEquals(byId, Map(1 -> "small", 2 -> payload, 3 -> payload, 4 -> payload))
  }

  test("incomplete upstream batch releases leader flights so intra-batch followers fall back without hanging") {
    for
      calls <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(calls.getAndUpdate(_ + 1)).flatMap {
            case 0 => Stream.empty // upstream returns empty response for the batch leader
            case _ => Stream.emits(req.body.toList).flatMap(wr => okFrames(wr.id, "\"fallback\""))
          }
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test-incomplete-batch")
      batch = RPCRequest(
        WireBody.Built(
          RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("getSlot", id = 1), mkJrpcRequest("getSlot", id = 2)))
        )
      )
      out   <- collectBody(coalesce(batch), Shape.Multiple)
      count <- calls.get
    yield
      assertEquals(count, 2)
      val arr = io.circe.parser.parse(out).fold(e => fail(s"invalid out ($e)"), _.asArray.get)
      assertEquals(arr.size, 1)
      assertEquals(arr.head.hcursor.get[Int]("id"), Right(2))
      assertEquals(arr.head.hcursor.get[String]("result"), Right("fallback"))
  }

  test("batch with duplicate request IDs bypasses coalescing to avoid cross-request response misrouting") {
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          Stream.eval(calls.getAndUpdate(_ + 1)).flatMap { n =>
            val gate = if n == 0 then Stream.exec(started.complete(()) *> release.get) else Stream.empty
            // Return B's response first even though A was requested first (both share id=1).
            val items = if req.body.toList.size > 1 then req.body.toList.reverse else req.body.toList
            gate ++ Stream.emits(items).flatMap(wr => okFrames(wr.id, s""""${wr.method.value}""""))
          }
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test-dup-id")
      dupBatch = RPCRequest(
        WireBody.Built(
          RequestBody.multiple(NonEmptyList.of(mkJrpcRequest("mA", id = 1), mkJrpcRequest("mB", id = 1)))
        )
      )
      fBatch  <- collectBody(coalesce(dupBatch), Shape.Multiple).start
      _       <- started.get
      fSingle <- collectBody(coalesce(rpcReq(RequestID.Num(99), "mA")), Shape.Single).start
      _       <- IO.sleep(20.millis)
      _       <- release.complete(())
      _       <- fBatch.joinWithNever
      rSingle <- fSingle.joinWithNever
      count   <- calls.get
    yield
      assertEquals(count, 2) // dup-id batch did not publish flights; single mA ran independently
      val jSingle = io.circe.parser.parse(rSingle).fold(e => fail(s"invalid rSingle ($e)"), identity)
      assertEquals(jSingle.hcursor.get[Int]("id"), Right(99))
      assertEquals(jSingle.hcursor.get[String]("result"), Right("mA"))
  }

  test("TOML config parses Coalesce") {
    val toml =
      """
        |[remote.backends.node]
        |type = "HttpEndpoint"
        |name = "node"
        |uri = "http://localhost:8899"
        |
        |[remote.backends.coalesced]
        |type = "Coalesce"
        |name = "coalesced"
        |remote = "node"
        |
        |[remote.frontends."/"]
        |httpPath = "/"
        |remote = "coalesced"
        |""".stripMargin

    val parsed = config.parse(toml, Map.empty)
    assert(parsed.isRight, s"expected valid config, got $parsed")
    val backends = parsed.toOption.get.remote.backends
    assertEquals(
      backends("coalesced"),
      RemoteDesc.Coalesce(RemoteDesc.Ref("node"), "coalesced")
    )
  }

  test("TOML config parses Coalesce with explicit batchObjectMaxBytes and rejects non-positive values") {
    def mkToml(maxBytes: Int) =
      s"""
         |[remote.backends.node]
         |type = "HttpEndpoint"
         |name = "node"
         |uri = "http://localhost:8899"
         |
         |[remote.backends.coalesced]
         |type = "Coalesce"
         |name = "coalesced"
         |remote = "node"
         |batchObjectMaxBytes = $maxBytes
         |
         |[remote.frontends."/"]
         |httpPath = "/"
         |remote = "coalesced"
         |""".stripMargin

    val valid = config.parse(mkToml(16 * 1024 * 1024), Map.empty)
    assert(valid.isRight, s"expected valid config, got $valid")
    assertEquals(
      valid.toOption.get.remote.backends("coalesced"),
      RemoteDesc.Coalesce(RemoteDesc.Ref("node"), "coalesced", batchObjectMaxBytes = 16 * 1024 * 1024)
    )

    assert(config.parse(mkToml(0), Map.empty).isLeft, "expected batchObjectMaxBytes = 0 to be rejected")
    assert(config.parse(mkToml(-10), Map.empty).isLeft, "expected negative batchObjectMaxBytes to be rejected")
  }

  test("raising batchObjectMaxBytes coalesces large Solana batch items without fallback") {
    val bigPayload = "z" * 4096

    def runWithCap(cap: Int): IO[(Int, String)] =
      for
        started <- Deferred[IO, Unit]
        release <- Deferred[IO, Unit]
        calls   <- Ref.of[IO, Int](0)
        inner = new Remote:
          override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
            Stream.eval(calls.getAndUpdate(_ + 1)).flatMap { n =>
              val gate = if n == 0 then Stream.exec(started.complete(()) *> release.get) else Stream.empty
              val objs = req.body.toList.map { wr =>
                s"""{"jsonrpc":"2.0","result":"$bigPayload","id":${wr.id.show}}"""
              }
              val raw = if objs.size == 1 then objs.head else objs.mkString("[", ",", "]")
              gate ++ Stream
                .emits(raw.getBytes(UTF_8).grouped(256).map(Chunk.array).toVector)
                .flatMap(Stream.chunk)
                .through(streams.decode)
            }
          override def healthCheck: Check = Check.always

        coalesce <- Coalesce.make(inner, "test-cap", batchObjectMaxBytes = cap)
        batch = RPCRequest(
          WireBody.Built(
            RequestBody.multiple(
              NonEmptyList.of(mkJrpcRequest("getBlock", id = 1), mkJrpcRequest("getSlot", id = 2))
            )
          )
        )
        fBatch    <- collectBody(coalesce(batch), Shape.Multiple).start
        _         <- started.get
        fFollower <- collectBody(coalesce(rpcReq(RequestID.Num(99), "getBlock")), Shape.Single).start
        _         <- IO.sleep(30.millis)
        _         <- release.complete(())
        _         <- fBatch.joinWithNever
        rFollower <- fFollower.joinWithNever
        count     <- calls.get
      yield (count, rFollower)

    for
      (smallCapCalls, smallCapResp) <- runWithCap(1024)
      (largeCapCalls, largeCapResp) <- runWithCap(16384)
    yield
      assertEquals(smallCapCalls, 2)
      assert(smallCapResp.contains(bigPayload))
      assertEquals(largeCapCalls, 1)
      assert(largeCapResp.contains(bigPayload))
  }

  test("TOML config parses Coalesce with explicit followerBufferChunks and rejects non-positive values") {
    def mkToml(chunks: Int) =
      s"""
         |[remote.backends.node]
         |type = "HttpEndpoint"
         |name = "node"
         |uri = "http://localhost:8899"
         |
         |[remote.backends.coalesced]
         |type = "Coalesce"
         |name = "coalesced"
         |remote = "node"
         |followerBufferChunks = $chunks
         |
         |[remote.frontends."/"]
         |httpPath = "/"
         |remote = "coalesced"
         |""".stripMargin

    val valid = config.parse(mkToml(256), Map.empty)
    assert(valid.isRight, s"expected valid config, got $valid")
    assertEquals(
      valid.toOption.get.remote.backends("coalesced"),
      RemoteDesc.Coalesce(RemoteDesc.Ref("node"), "coalesced", followerBufferChunks = 256)
    )

    assert(config.parse(mkToml(0), Map.empty).isLeft, "expected followerBufferChunks = 0 to be rejected")
    assert(config.parse(mkToml(-5), Map.empty).isLeft, "expected negative followerBufferChunks to be rejected")
  }

  test("leader disconnect after TTFB keeps upstream detached so active followers receive the full response") {
    val payload = "p" * 4096
    for
      started   <- Deferred[IO, Unit]
      release1  <- Deferred[IO, Unit]
      firstSent <- Deferred[IO, Unit]
      release2  <- Deferred[IO, Unit]
      calls     <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val wr    = req.body.values.head
          val json  = s"""{"jsonrpc":"2.0","result":"$payload","id":${wr.id.show}}"""
          val bytes = json.getBytes(UTF_8)
          val mid   = bytes.length / 2
          Stream.eval(calls.update(_ + 1) *> started.complete(()) *> release1.get) >>
            (Stream.chunk(Chunk.array(bytes.take(mid))) ++
              Stream.exec(firstSent.complete(()) *> release2.get) ++
              Stream.chunk(Chunk.array(bytes.drop(mid))))
              .through(streams.decode)
        override def healthCheck: Check = Check.always

      res <- Coalesce.resource(inner, "test-detach").use { coalesce =>
        for
          fLeader   <- coalesce(rpcReq(RequestID.Num(1), "getBlock")).take(1).compile.drain.start
          _         <- started.get
          fFollower <- collectBody(coalesce(rpcReq(RequestID.Num(2), "getBlock"))).start
          _         <- IO.sleep(20.millis)
          _         <- release1.complete(())
          _         <- firstSent.get
          // Leader stops consuming after the first frame (simulating mid-stream disconnect).
          _         <- fLeader.joinWithNever
          _         <- IO.sleep(20.millis)
          _         <- release2.complete(())
          rFollower <- fFollower.joinWithNever
          count     <- calls.get
        yield (count, rFollower)
      }
    yield
      val (count, rFollower) = res
      assertEquals(count, 1)
      assertEquals(rFollower, s"""{"jsonrpc":"2.0","result":"$payload","id":2}""")
  }

  test("slow follower channel overflow records aborted metric; raising followerBufferChunks prevents truncation") {
    val payload = "m" * (20 * 128) // ~20 chunks when split in 128-byte chunks

    def runWithBuffer(bufChunks: Int): IO[(Either[Throwable, String], List[MetricsProbe.Point])] =
      for
        resultRef <- Ref.of[IO, Either[Throwable, String]](Right(""))
        metrics   <- MetricsProbe.collect { meter =>
          for
            started     <- Deferred[IO, Unit]
            release     <- Deferred[IO, Unit]
            leaderDone  <- Deferred[IO, Unit]
            instruments <- CoalesceInstruments.init(meter)
            gatedInner = new Remote:
              override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
                val wr    = req.body.values.head
                val json  = s"""{"jsonrpc":"2.0","id":${wr.id.show},"result":"$payload"}"""
                val bytes = json.getBytes(UTF_8)
                Stream.eval(started.complete(()) *> release.get) >>
                  Stream
                    .emits(bytes.grouped(128).map(Chunk.array).toVector)
                    .flatMap(Stream.chunk)
                    .through(streams.decode)
              override def healthCheck: Check = Check.always
            _ <- Coalesce
              .resource(
                gatedInner,
                "test-overflow-metric",
                instruments = instruments,
                followerBufferChunks = bufChunks
              )
              .use { coalesce =>
                for
                  fLeader <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getBlock")))
                    .guarantee(
                      leaderDone.complete(()).void
                    )
                    .start
                  _ <- started.get
                  // Slow follower pauses after receiving the first frame until the leader finishes.
                  fFollower <- coalesce(rpcReq(RequestID.Num(2), "getBlock")).zipWithIndex
                    .evalMap { case (frame, idx) =>
                      if idx == 0 then leaderDone.get.as(frame) else IO.pure(frame)
                    }
                    .through(streams.encode(Shape.Single))
                    .compile
                    .toList
                    .map(chunks => new String(Chunk.concat(chunks).toArray, UTF_8))
                    .attempt
                    .start
                  _   <- IO.sleep(20.millis)
                  _   <- release.complete(())
                  _   <- fLeader.joinWithNever
                  res <- fFollower.joinWithNever
                  _   <- resultRef.set(res)
                yield ()
              }
          yield ()
        }
        res <- resultRef.get
      yield (res, MetricsProbe.counterPoints(metrics, "lobster_remote_coalesce_aborted_number"))

    for
      (smallRes, smallMetrics) <- runWithBuffer(2)
      (largeRes, largeMetrics) <- runWithBuffer(64)
    yield
      assert(smallRes.isLeft, s"expected slow follower to fail on tiny buffer, got $smallRes")
      assertEquals(
        smallMetrics,
        List(
          MetricsProbe.Point(
            Map("remote.name" -> "test-overflow-metric", "method" -> "getBlock", "reason" -> "overflow"),
            1L
          )
        )
      )
      assertEquals(largeRes, Right(s"""{"jsonrpc":"2.0","id":2,"result":"$payload"}"""))
      assertEquals(largeMetrics, Nil)
  }

  test("requests with different metadata (query params) are not coalesced") {
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val id  = req.body.values.head.id
          val tag = req.metadata.getOrElse("route", "default")
          Stream.eval(calls.update(_ + 1) *> started.complete(()) *> release.get) >>
            okFrames(id, s""""$tag"""")
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      reqA = RPCRequest(
        WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("getSlot"), None))),
        Map("route" -> "a")
      )
      reqB = RPCRequest(
        WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(2), RpcMethod("getSlot"), None))),
        Map("route" -> "b")
      )
      f1    <- collectBody(coalesce(reqA)).start
      _     <- started.get
      f2    <- collectBody(coalesce(reqB)).start
      _     <- IO.sleep(20.millis)
      _     <- release.complete(())
      r1    <- f1.joinWithNever
      r2    <- f2.joinWithNever
      count <- calls.get
    yield
      assertEquals(count, 2)
      assertEquals(r1, """{"jsonrpc":"2.0","id":1,"result":"a"}""")
      assertEquals(r2, """{"jsonrpc":"2.0","id":2,"result":"b"}""")
  }

  test("follower string id with quotes or backslashes is JSON-escaped and BodyEnd metadata is preserved") {
    val meta = Chunk.array(""", "__metadata": {"__lobster_origin": "node1"}""".getBytes(UTF_8))
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val id = req.body.values.head.id
          Stream.eval(started.complete(()) *> release.get) >>
            okFrames(id, "1").map:
              case end: ResponseFrame.BodyEnd => end.copy(metadata = Some(meta))
              case frame                      => frame
        override def healthCheck: Check = Check.always

      coalesce <- Coalesce.make(inner, "test")
      f1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getSlot"))).start
      _        <- started.get
      f2       <- collectBody(coalesce(rpcReq(RequestID.Txt("a\"b\\c"), "getSlot"))).start
      _        <- IO.sleep(20.millis)
      _        <- release.complete(())
      r1       <- f1.joinWithNever
      r2       <- f2.joinWithNever
    yield
      assertEquals(r1, """{"jsonrpc":"2.0","id":1,"result":1, "__metadata": {"__lobster_origin": "node1"}}""")
      assertEquals(r2, """{"jsonrpc":"2.0","id":"a\"b\\c","result":1, "__metadata": {"__lobster_origin": "node1"}}""")
  }

  test("coalescing a JSON-RPC V1 HttpRemote shifts IDContext bounds and splices follower id cleanly") {
    import cats.effect.Resource
    import org.http4s.*
    import org.http4s.client.Client
    import org.http4s.headers.`Content-Type`

    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      client = Client[IO] { _ =>
        Resource.eval(
          calls.update(_ + 1) *> started.complete(()) *> release.get.as(
            Response[IO](Status.Ok)
              .withEntity("""{"result":"0xabc","error":null,"id":1}""")
              .withContentType(`Content-Type`(MediaType.application.json))
          )
        )
      }
      httpRemote = HttpRemote(client, Uri.unsafeFromString("http://localhost:8332"), Check.always, Version.V1, "btc")
      coalesce <- Coalesce.make(httpRemote, "coalesced-btc")
      f1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getblockcount"))).start
      _        <- started.get
      f2       <- collectBody(coalesce(rpcReq(RequestID.Num(42), "getblockcount"))).start
      _        <- IO.sleep(20.millis)
      _        <- release.complete(())
      r1       <- f1.joinWithNever
      r2       <- f2.joinWithNever
      count    <- calls.get
    yield
      assertEquals(count, 1)
      assertEquals(r1, """{"jsonrpc":"2.0","result":"0xabc","error":null,"id":1}""")
      assertEquals(r2, """{"jsonrpc":"2.0","result":"0xabc","error":null,"id":42}""")
  }

  test("coalescing over Failover handles single-chunk responses split into separate Header and BodyEnd chunks") {
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      primary = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val id = req.body.values.head.id
          Stream.eval(calls.update(_ + 1) *> started.complete(()) *> release.get) >> okFrames(id, "\"from-primary\"")
        override def healthCheck: Check = Check.always
      secondary = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          okFrames(req.body.values.head.id, "\"from-secondary\"")
        override def healthCheck: Check = Check.always

      failover = Failover(primary, secondary)
      coalesce <- Coalesce.make(failover, "coalesced-failover")
      f1       <- collectBody(coalesce(rpcReq(RequestID.Num(1), "getSlot"))).start
      _        <- started.get
      f2       <- collectBody(coalesce(rpcReq(RequestID.Num(99), "getSlot"))).start
      _        <- IO.sleep(20.millis)
      _        <- release.complete(())
      r1       <- f1.joinWithNever
      r2       <- f2.joinWithNever
      count    <- calls.get
    yield
      assertEquals(count, 1)
      assertEquals(r1, """{"jsonrpc":"2.0","id":1,"result":"from-primary"}""")
      assertEquals(r2, """{"jsonrpc":"2.0","id":99,"result":"from-primary"}""")
  }

  test("single-chunk fast-path falls back cleanly when IDContext bounds are out of range") {
    for
      started <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      calls   <- Ref.of[IO, Int](0)
      inner = new Remote:
        override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
          val id = req.body.values.head.id
          Stream.eval(calls.getAndUpdate(_ + 1)).flatMap {
            case 0 =>
              val raw    = s"""{"jsonrpc":"2.0","id":${id.show},"result":1}""".getBytes("UTF-8")
              val badCtx = IDContext(id, 0, raw.length + 10)
              Stream.eval(started.complete(()) *> release.get) >>
                Stream.chunk(
                  Chunk(
                    ResponseFrame.Header(Chunk.array(raw.dropRight(1))),
                    ResponseFrame.BodyEnd(Chunk.array(raw.takeRight(1)), Some(badCtx))
                  )
                )
            case _ =>
              okFrames(id, "2")
          }
        override def healthCheck: Check = Check.always

      inFlight = new java.util.concurrent.ConcurrentHashMap[Coalesce.Key, Coalesce.Flight]()
      coalesce = new Coalesce(inner, inFlight, "coalesced-bad-bounds")
      f1 <- collectBody(coalesce(rpcReq(RequestID.Num(1), "eth_blockNumber"))).start
      _  <- started.get
      f2 <- collectBody(coalesce(rpcReq(RequestID.Num(2), "eth_blockNumber"))).start
      _  <- {
        def awaitFollower: IO[Unit] =
          IO.delay(Option(inFlight.get(Coalesce.Key("eth_blockNumber", None, Map.empty)))).flatMap {
            case Some(flight) =>
              flight.state.get.flatMap {
                case Coalesce.FlightState.Open(fs) if fs.nonEmpty => IO.unit
                case _                                            => IO.sleep(5.millis) *> awaitFollower
              }
            case None => IO.sleep(5.millis) *> awaitFollower
          }
        awaitFollower
      }
      _     <- release.complete(())
      r1    <- f1.joinWithNever
      r2    <- f2.joinWithNever
      count <- calls.get
    yield
      assertEquals(count, 2)
      assertEquals(r1, """{"jsonrpc":"2.0","id":1,"result":1}""")
      assertEquals(r2, """{"jsonrpc":"2.0","id":2,"result":2}""")
  }
