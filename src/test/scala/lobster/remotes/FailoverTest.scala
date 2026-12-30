// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Ref
import cats.syntax.all.*
import fs2.Chunk
import fs2.Stream
import io.circe.Json
import io.circe.syntax.*
import lobster.*
import lobster.Fixtures.*
import lobster.remotes.FailoverTest.*
import org.http4s.*
import scala.collection.immutable.HashSet

class FailoverTest extends munit.CatsEffectSuite {
  private val secondaryRemote = RemoteMock(2, healthy = true)

  test("when primary is healthy but response is in error") {
    val primaryRemote = ErrorRemoteMock(1, healthy = true)
    val remote        = RemoteClient(
      Failover(
        primary = primaryRemote,
        secondary = secondaryRemote
      )
    )

    remote.process(someRequest).flatMap { res =>
      IO(
        assertEquals(
          res,
          CompletedResponse.simpleMockWithID(someJrpcRequest.id, 2)
        )
      )
    }
  }

  test("a configured non-failover error code is returned as-is without failing over") {
    val primaryRemote = CodedErrorRemoteMock(32015, healthy = true)
    val remote        = RemoteClient(Failover(primaryRemote, secondaryRemote, nonFailoverErrorCodes = Set(32015)))

    val expected = CompletedResponse(
      Status.Ok,
      HashSet(
        Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id"      -> 1.asJson,
          "error"   -> Json.obj("code" -> 32015.asJson, "message" -> "fake".asJson)
        )
      )
    )
    remote.process(someRequest).flatMap(res => IO(assertEquals(res, expected)))
  }

  test("batch: only errors without a configured non-failover code reach the fallback, each response once") {
    val remote =
      RemoteClient(Failover(MixedErrorRemoteMock(healthy = true), secondaryRemote, nonFailoverErrorCodes = Set(32015)))
    val request = someRequest.withBody(
      RequestBody.multiple(
        NonEmptyList.of(
          mkJrpcRequest("method1", id = 1),
          mkJrpcRequest("method1", id = 2),
          mkJrpcRequest("method1", id = 3)
        )
      )
    )
    val expected = CompletedResponse(
      Status.Ok,
      HashSet(
        Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "result" -> 1.asJson),
        Json.obj(
          "jsonrpc" -> "2.0".asJson,
          "id"      -> 2.asJson,
          "error"   -> Json.obj("code" -> 32015.asJson, "message" -> "fake".asJson)
        ),
        Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 3.asJson, "result" -> 2.asJson)
      )
    )
    remote.process(request).flatMap(res => IO(assertEquals(res, expected)))
  }

  test("an error code not configured as non-failover still fails over") {
    val primaryRemote = CodedErrorRemoteMock(-32000, healthy = true)
    val remote        = RemoteClient(Failover(primaryRemote, secondaryRemote, nonFailoverErrorCodes = Set(32015)))

    remote
      .process(someRequest)
      .flatMap(res => IO(assertEquals(res, CompletedResponse.simpleMockWithID(someJrpcRequest.id, 2))))
  }

  test("when primary is unhealthy, secondary serves and errors are not failed over to the unhealthy primary") {
    // someJrpcRequest.id = RequestID.Num(1); ErrorRemoteMock uses its `i` as the error frame id
    val primaryRemote  = RemoteMock(42, healthy = false)
    val errorSecondary = ErrorRemoteMock(1, healthy = true)
    val remote         = RemoteClient(
      Failover(
        primary = primaryRemote,
        secondary = errorSecondary
      )
    )

    // primary is unhealthy, so the secondary is the only attempt; its error is returned as-is
    // (never bounced back to the unhealthy primary, so result 42 must not appear).
    val expected =
      CompletedResponse(
        Status.Ok,
        HashSet(
          Json.obj(
            "jsonrpc" -> "2.0".asJson,
            "id"      -> 1.asJson,
            "error"   -> Json.obj("code" -> 1.asJson, "message" -> "fake".asJson)
          )
        )
      )

    remote.process(someRequest).flatMap(res => IO(assertEquals(res, expected)))
  }

  test("when primary is healthy but in error, an unhealthy secondary is still tried") {
    val remote = RemoteClient(Failover(ErrorRemoteMock(1, healthy = true), RemoteMock(2, healthy = false)))

    remote
      .process(someRequest)
      .flatMap(res => IO(assertEquals(res, CompletedResponse.simpleMockWithID(someJrpcRequest.id, 2))))
  }

  test("when primary is healthy but returns an empty result, an unhealthy secondary is still tried") {
    val remote = RemoteClient(Failover(EmptyResultRemoteMock(healthy = true), RemoteMock(2, healthy = false)))

    remote
      .process(someRequest)
      .flatMap(res => IO(assertEquals(res, CompletedResponse.simpleMockWithID(someJrpcRequest.id, 2))))
  }

  test("when both remotes are unhealthy, secondary is tried instead of returning unavailable") {
    val remote = RemoteClient(Failover(RemoteMock(1, healthy = false), RemoteMock(2, healthy = false)))

    remote
      .process(someRequest)
      .flatMap(res => IO(assertEquals(res, CompletedResponse.simpleMockWithID(someJrpcRequest.id, 2))))
  }

  test("batched requests when primary is healthy but some responses are in error") {
    val primaryRemote = SemiErrorRemoteMock(1, healthy = true)
    val remote        = RemoteClient(
      Failover(
        primary = primaryRemote,
        secondary = secondaryRemote
      )
    )

    val request = someRequest.withBody(
      RequestBody.multiple(
        NonEmptyList.of(
          mkJrpcRequest("method1", id = 1),
          mkJrpcRequest("method2", id = 2),
          mkJrpcRequest("method1", id = 3),
          mkJrpcRequest("method2", id = 4)
        )
      )
    )

    val expected =
      CompletedResponse(
        Status.Ok,
        HashSet(
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 1.asJson, "result" -> 1.asJson),
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 2.asJson, "result" -> 2.asJson),
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 3.asJson, "result" -> 1.asJson),
          Json.obj("jsonrpc" -> "2.0".asJson, "id" -> 4.asJson, "result" -> 2.asJson)
        )
      )

    remote
      .process(request)
      .flatMap(obtained => IO(assertEquals(obtained, expected)))
  }

  test("streams non-error frames immediately without buffering until primary completes") {
    for
      gate <- Deferred[IO, Unit]
      header = ResponseFrame.Header(
        Chunk.array("""{"jsonrpc":"2.0","id":1,"result":""".getBytes("UTF-8")),
        IDContext.Pending
      )
      body    = ResponseFrame.Body(Chunk.array("123".getBytes("UTF-8")), IDContext.Pending)
      end     = ResponseFrame.BodyEnd(Chunk.array("}".getBytes("UTF-8")), IDContext.Absent)
      primary = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.emits(List(header, body)) ++ Stream.eval(gate.get).drain ++ Stream.emit(end)
        override val healthCheck: Check = Check(true)
      failover = Failover(primary = primary, secondary = secondaryRemote)
      // Taking the first 2 frames must succeed before `gate` is ever completed.
      firstTwo <- failover(RPCRequest(someRequest.body)).take(2).compile.toList
    yield assertEquals(firstTwo, List(header, body))
  }

  test("dispatches contiguous batch errors to secondary in a single call") {
    for
      calls <- Ref.of[IO, List[List[RequestID]]](Nil)
      countingSecondary = new Remote:
        override def apply(req: RPCRequest): ResponseStream =
          calls.update(_ :+ req.body.toList.map(_.id)).thenRespond(secondaryRemote(req))
        override val healthCheck: Check = Check(true)
      contiguousErrorPrimary = new Remote:
        override def apply(req: RPCRequest): ResponseStream = TestStream:
          Stream.emits(req.body.toList.flatMap { r =>
            r.id match
              case RequestID.Num(2) | RequestID.Num(3) =>
                List(ResponseFrame.lobsterErrorResponse(r.id, jrpcError(Json.Null).get))
              case _ => mkFrames(r.id, 1.asJson)
          })
        override val healthCheck: Check = Check(true)
      remote = RemoteClient(
        Failover(
          primary = contiguousErrorPrimary,
          secondary = countingSecondary
        )
      )
      request = someRequest.withBody(
        RequestBody.multiple(
          NonEmptyList.of(
            mkJrpcRequest("method1", id = 1),
            mkJrpcRequest("method2", id = 2),
            mkJrpcRequest("method1", id = 3),
            mkJrpcRequest("method2", id = 4)
          )
        )
      )
      _        <- remote.process(request)
      recorded <- calls.get
    yield assertEquals(recorded, List(List(RequestID.Num(2), RequestID.Num(3))))
  }

  test("only unambiguous IDs can be retried in a batch") {
    val calls   = NonEmptyList.of(mkJrpcRequest("first", 1), mkJrpcRequest("second", 1), mkJrpcRequest("third", 2))
    val req     = someRequest.withBody(RequestBody.multiple(calls))
    val err     = jrpcError(Json.Null).get
    val primary = new Remote:
      def apply(req: RPCRequest): ResponseStream = ResponseStream.errors(req.body.toList.map(_.id), err)
      def healthCheck: Check                     = Check.always
    for
      seen <- IO.ref(List.empty[WireRequest])
      secondary = new Remote:
        def apply(req: RPCRequest): ResponseStream = seen.update(_ ++ req.body.toList).thenRespond(secondaryRemote(req))
        def healthCheck: Check                     = Check.always
      frames  <- Failover(primary, secondary)(req).compile.toList
      retried <- seen.get
    yield
      assertEquals(retried, List(calls.last))
      assertEquals(frames.take(2), List.fill(2)(ResponseFrame.lobsterErrorResponse(RequestID.Num(1), err)))
  }

  test("an eligible error larger than 16 MiB still fails over by default") {
    val error   = ResponseFrame.lobsterErrorResponse(someJrpcRequest.id, jrpcError(Json.Null).get)
    val header  = ResponseFrame.ErrorHeader(error.chunk.dropRight(1), error.error)
    val padding = ResponseFrame.ErrorBody(Chunk.array(Array.fill[Byte](1024 * 1024)(' '.toByte)), error.error)
    val end     = error.copy(chunk = error.chunk.takeRight(1))
    val primary = new Remote:
      def apply(req: RPCRequest): ResponseStream = TestStream(
        Stream.emit(header) ++ Stream.emits(List.fill(16)(padding)) ++ Stream.emit(end)
      )
      def healthCheck: Check = Check.always
    Failover(primary, secondaryRemote)(someRequest).completions.compile.toList.map { completed =>
      assertEquals(completed.size, 1)
      assert(completed.head.isInstanceOf[ResponseStream.Completion.Success])
    }
  }

  test("failover retries at the byte limit and forwards every frame one byte over it") {
    val error   = ResponseFrame.lobsterErrorResponse(someJrpcRequest.id, jrpcError(Json.Null).get)
    val header  = ResponseFrame.ErrorHeader(error.chunk.dropRight(1), error.error)
    val end     = error.copy(chunk = error.chunk.takeRight(1))
    val primary = new Remote:
      def apply(req: RPCRequest): ResponseStream = TestStream(Stream.emit(header) ++ Stream.emit(end))
      def healthCheck: Check                     = Check.always
    def run(bytes: Long) =
      val limit = ResponseBufferLimit.fromBytes(bytes).fold(fail(_), identity)
      Failover(primary, secondaryRemote, bufferLimit = limit)(someRequest).testFrames.compile.toList
    for
      exact    <- run(error.byteSize)
      over     <- run(error.byteSize - 1)
      expected <- secondaryRemote(someRequest).testFrames.compile.toList
    yield
      assertEquals(exact, expected)
      assertEquals(over, List(header, end))
  }

  test("single-request failover preserves Shape.Single on secondary") {
    for
      seenShapes <- Ref.of[IO, List[Shape]](Nil)
      capturingSecondary = new Remote:
        override def apply(req: RPCRequest): ResponseStream =
          seenShapes.update(_ :+ req.body.shape).thenRespond(secondaryRemote(req))
        override val healthCheck: Check = Check(true)
      remote = RemoteClient(Failover(primary = ErrorRemoteMock(1, healthy = true), secondary = capturingSecondary))
      res    <- remote.process(someRequest)
      shapes <- seenShapes.get
    yield
      assertEquals(res, CompletedResponse.simpleMockWithID(someJrpcRequest.id, 2))
      assertEquals(shapes, List(Shape.Single))
  }

  test("preserves chunk grouping of non-error frames") {
    val header =
      ResponseFrame.Header(Chunk.array("""{"jsonrpc":"2.0","id":1,"result":1""".getBytes("UTF-8")), IDContext.Pending)
    val end     = ResponseFrame.BodyEnd(Chunk.array("}".getBytes("UTF-8")), IDContext.Absent)
    val primary = new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.chunk(Chunk(header, end))
      override val healthCheck: Check = Check(true)
    val failover = Failover(primary = primary, secondary = secondaryRemote)
    failover(RPCRequest(someRequest.body)).chunks.compile.toList.map { chunks =>
      assertEquals(chunks, List(Chunk(header, end)))
    }
  }

  test("forwards unmappable error frames (id = None) instead of dropping them to Stream.empty") {
    val errCtx  = ErrorContext(ErrorSource.Node, Some(-32000), Some("null id error"))
    val errHead = ResponseFrame.ErrorHeader(
      Chunk.array("""{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"null id error"}""".getBytes("UTF-8")),
      errCtx
    )
    val errEnd  = ResponseFrame.ErrorBodyEnd(Chunk.array("}".getBytes("UTF-8")), IDContext.Absent, errCtx)
    val primary = new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.chunk(Chunk(errHead, errEnd))
      override val healthCheck: Check = Check(true)
    val failover = Failover(primary = primary, secondary = secondaryRemote)
    failover(RPCRequest(someRequest.body)).compile.toList.map { frames =>
      assertEquals(frames, List(errHead, errEnd))
    }
  }

  test("a streamed error cannot switch to retry after its header has been forwarded") {
    val end     = ResponseFrame.lobsterErrorResponse(someJrpcRequest.id, jrpcError(Json.Null).get)
    val head    = ResponseFrame.ErrorHeader(end.chunk.take(1), end.error.copy(code = Some(32015)))
    val tail    = end.copy(chunk = end.chunk.drop(1))
    val primary = new Remote:
      def apply(req: RPCRequest): ResponseStream = TestStream(Stream.emit(head) ++ Stream.emit(tail))
      def healthCheck: Check                     = Check.always
    Failover(primary, secondaryRemote, nonFailoverErrorCodes = Set(32015))(someRequest).compile.toList.map { frames =>
      assertEquals(frames, List(head, tail))
    }
  }

  test("an unmappable error next to a retryable one survives failover") {
    val retry   = ResponseFrame.lobsterErrorResponse(someJrpcRequest.id, jrpcError(Json.Null).get)
    val unknown = retry.copy(id = IDContext.Absent)
    val primary = new Remote:
      def apply(req: RPCRequest): ResponseStream = TestStream(Stream(unknown, retry))
      def healthCheck: Check                     = Check.always
    Failover(primary, secondaryRemote)(someRequest).compile.toList.map { frames =>
      assertEquals(frames.head, unknown)
      assertEquals(frames.size, 2)
      assert(!frames.last.isError)
    }
  }

  test("failoverOnEmptyResult controls whether ErrorSource.EmptyResult triggers failover") {
    val emptyPrimary = new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.emit(
          ResponseFrame.ErrorBodyEnd(
            Chunk.array("""{"jsonrpc":"2.0","id":1,"result":null}""".getBytes("UTF-8")),
            IDContext(RequestID.Num(1), 0, 0),
            ErrorContext(ErrorSource.EmptyResult)
          )
        )
      override val healthCheck: Check = Check(true)

    val okSecondary = new Remote:
      override def apply(req: RPCRequest): ResponseStream = TestStream:
        Stream.emit(
          ResponseFrame.BodyEnd(
            Chunk.array("""{"jsonrpc":"2.0","id":1,"result":"from-secondary"}""".getBytes("UTF-8")),
            IDContext(RequestID.Num(1), 0, 0)
          )
        )
      override val healthCheck: Check = Check(true)

    val sampleReq =
      RPCRequest(WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("eth_blockNumber"), None))))

    for
      res1 <- Failover(emptyPrimary, okSecondary, failoverOnEmptyResult = true)(sampleReq).compile.toList
      _    <- IO(assert(new String(res1.flatMap(_.bytes.toArray).toArray, "UTF-8").contains("from-secondary")))
      res2 <- Failover(emptyPrimary, okSecondary, failoverOnEmptyResult = false)(sampleReq).compile.toList
      _    <- IO(assert(res2.exists {
        case ResponseFrame.ErrorBodyEnd(_, _, ErrorContext(ErrorSource.EmptyResult, _, _)) => true
        case _                                                                             => false
      }))
    yield ()
  }

  test("FailoverHealthMode.All requires both remotes healthy while Any requires only one") {
    val h = RemoteMock(1, healthy = true)
    val u = RemoteMock(2, healthy = false)
    for
      allMixed <- Failover(h, u, mode = FailoverHealthMode.All).healthCheck.get
      allBoth  <- Failover(h, h, mode = FailoverHealthMode.All).healthCheck.get
      anyMixed <- Failover(h, u, mode = FailoverHealthMode.Any).healthCheck.get
      anyNone  <- Failover(u, u, mode = FailoverHealthMode.Any).healthCheck.get
    yield
      assertEquals(allMixed, false)
      assertEquals(allBoth, true)
      assertEquals(anyMixed, true)
      assertEquals(anyNone, false)
  }

}

object FailoverTest:

  def jrpcError(data: Json): Option[JrpcError] =
    JrpcError(1, "fake", data.some).some

  private def mkFrames(id: RequestID, result: Json): List[ResponseFrame] =
    val idJson = id match
      case RequestID.Num(v) => v.asJson
      case RequestID.Txt(v) => v.asJson
    val json  = Json.obj("jsonrpc" -> "2.0".asJson, "id" -> idJson, "result" -> result)
    val bytes = json.noSpaces.getBytes("UTF-8")
    List(Fixtures.bodyEnd(bytes, id))

  case class ErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      Stream(ResponseFrame.lobsterErrorResponse(RequestID.Num(i), jrpcError(Json.Null).get))

    override val healthCheck: Check = Check(healthy)

  private def nodeErrorResponse(id: RequestID, error: JrpcError): ResponseFrame.ErrorBodyEnd =
    val base = ResponseFrame.lobsterErrorResponse(id, error)
    base.copy(error = base.error.copy(source = ErrorSource.Node))

  case class CodedErrorRemoteMock(code: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / "coded", Query.empty)
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      Stream(nodeErrorResponse(RequestID.Num(1), JrpcError(code, "fake", None)))

    override val healthCheck: Check = Check(healthy)

  case class EmptyResultRemoteMock(healthy: Boolean) extends Remote:
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      Stream(
        ResponseFrame.ErrorBodyEnd(
          Chunk.array("""{"jsonrpc":"2.0","id":1,"result":null}""".getBytes("UTF-8")),
          IDContext(RequestID.Num(1), 0, 0),
          ErrorContext(ErrorSource.EmptyResult)
        )
      )

    override val healthCheck: Check = Check(healthy)

  // id 1 succeeds, id 2 fails with a non-failover code, id 3 fails with another code.
  case class MixedErrorRemoteMock(healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / "mixed", Query.empty)
    override def apply(req: RPCRequest): ResponseStream = TestStream:
      Stream.emits(req.body.toList.flatMap { r =>
        r.id match
          case RequestID.Num(2) => List(nodeErrorResponse(r.id, JrpcError(32015, "fake", None)))
          case RequestID.Num(3) => List(nodeErrorResponse(r.id, JrpcError(-32000, "fake", None)))
          case _                => mkFrames(r.id, 1.asJson)
      })

    override val healthCheck: Check = Check(healthy)

  case class SemiErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)

    override def apply(req: RPCRequest): ResponseStream = TestStream:
      val responses = req.body.toList.flatMap { req =>
        req.id match
          case RequestID.Num(id) if id % 2 == 0 =>
            List(ResponseFrame.lobsterErrorResponse(req.id, jrpcError(Json.Null).get))
          case _ => mkFrames(req.id, i.asJson)
      }
      Stream.emits(responses)

    override val healthCheck: Check = Check(healthy)

  case class EmptyResultErrorRemoteMock(i: Int, healthy: Boolean) extends Remote:
    val uri: Uri = Uri(None, None, Uri.Path.Root / "mock" / "remote" / i, Query.empty)

    override def apply(req: RPCRequest): ResponseStream = TestStream:
      Stream.eval(IO.delay(println(s"$this got request with body: ${req.body}"))).flatMap { _ =>
        val responses = req.body.toList.flatMap { req =>
          req.id match
            case RequestID.Num(id) if id % 2 == 1 =>
              List(ResponseFrame.lobsterErrorResponse(req.id, jrpcError(Json.Null).get))
            case _ => mkFrames(req.id, s"remote $i".asJson)
        }
        Stream.emits(responses)
      }

    override val healthCheck: Check = Check(healthy)
