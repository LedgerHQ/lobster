// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import cats.effect.ResourceIO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import fs2.Stream
import java.util.concurrent.atomic.AtomicInteger
import lobster.*
import lobster.streams.encode
import org.http4s.HttpRoutes
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.Uri
import org.http4s.ember.client.EmberClientBuilder

class HttpRemoteTest extends munit.CatsEffectSuite {
  private val portNumber: AtomicInteger = AtomicInteger(10_200)

  def sut(
      server: HttpRoutes[IO],
      version: Version = Version.V2,
      name: String = "test",
      exposeMetadata: Boolean = false
  ): ResourceIO[List[ResponseFrame]] = {
    val port = portNumber.getAndIncrement()
    for {
      _            <- Fixtures.serve(server, port)
      remoteClient <- EmberClientBuilder.default[IO].build
      remote = HttpRemote(
        remoteClient,
        Uri.unsafeFromString(s"http://localhost:$port"),
        Check.always,
        version,
        name = name,
        exposeMetadata = exposeMetadata
      )
      request = RPCRequest(
        body = WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("getblockcount"), None)))
      )
      frames <- Resource.eval(remote(request).compile.toList)
    } yield frames
  }

  test("a clean HTTP 200 EOF fills only missing responses, including repeated IDs") {
    val wire   = WireRequest(RequestID.Num(1), RpcMethod("getblockcount"), None)
    val single = RequestBody.single(wire)
    val batch  = RequestBody.multiple(cats.data.NonEmptyList.of(wire, wire))
    val first  = """{"id":1,"result":42}"""
    List(("", single), ("[]", single), (s"[$first,", batch), (s"[$first]", batch)).traverse_ { (body, request) =>
      val client = org.http4s.client.Client[IO](_ => Resource.pure(Http4sResponse[IO](Status.Ok).withEntity(body)))
      val remote = HttpRemote(client, Uri.unsafeFromString("http://localhost:1"), Check.always, Version.V2, "test")
      remote(RPCRequest(WireBody.Built(request))).completions.compile.toList.map { replies =>
        assertEquals(replies.size, request.values.size, body)
        assertEquals(replies.count(_.isInstanceOf[ResponseStream.Completion.Success]), request.values.size - 1)
        assert(replies.last match
          case ResponseStream.Completion.Failure(ctx: IDContext.Found, err) =>
            ctx.value == wire.id && err.source.isInstanceOf[ErrorSource.Transport]
          case _ => false)
      }
    }
  }

  test("duplicate and unrelated replies cannot hide missing IDs at clean EOF") {
    val one     = WireRequest(RequestID.Num(1), RpcMethod("getblockcount"), None)
    val two     = one.copy(id = RequestID.Num(2))
    val request = RequestBody.multiple(cats.data.NonEmptyList.of(one, two, two))
    val cases   = List(
      """{"id":1,"result":44}"""                                        -> List(two.id),
      """{"id":99,"result":44}"""                                       -> List(two.id),
      """{"id":null,"result":44}"""                                     -> List(two.id),
      """{"result":44}"""                                               -> List(two.id),
      """{"id":2,"result":44}"""                                        -> Nil,
      """{"id":null,"error":{"code":-32700,"message":"parse error"}}""" -> Nil
    )
    cases.traverse_ { (extra, missing) =>
      val body   = s"""[{"id":1,"result":42},{"id":2,"result":43},$extra]"""
      val client = org.http4s.client.Client[IO](_ => Resource.pure(Http4sResponse[IO](Status.Ok).withEntity(body)))
      val remote = HttpRemote(client, Uri.unsafeFromString("http://localhost:1"), Check.always, Version.V2, "test")
      remote(RPCRequest(WireBody.Built(request))).completions.compile.toList.map { replies =>
        val recovered = replies.collect {
          case ResponseStream.Completion.Failure(ctx: IDContext.Found, ErrorContext(_: ErrorSource.Transport, _, _)) =>
            ctx.value
        }
        assertEquals(recovered, missing, body)
      }
    }
  }

  test("when remote returns 200") {
    sut(Http4sRemoteTest.okJrpc).use { frames =>
      Stream.emits[IO, ResponseFrame](frames).through(ResponseFrameTestSupport.toJson).compile.toList.flatMap { jsons =>
        IO {
          assert(jsons.nonEmpty, fail("expected a non-empty response"))
          assert(jsons.forall(_.hcursor.get[Int]("result").isRight), jsons)
          assertEquals(jsons.head.hcursor.get[Int]("id"), Right(1))
        }
      }
    }
  }

  test("when remote returns 404") {
    sut(Http4sRemoteTest.notFoundRoute).use { frames =>
      IO(assert(frames.nonEmpty, "expected non-empty frames for a 404 response"))
    }
  }

  test("when remote returns 500") {
    sut(Http4sRemoteTest.internalServerErrorRoute).use { frames =>
      IO(assert(frames.nonEmpty, "expected non-empty frames for a 500 response"))
    }
  }

  test("when remote returns a JsonRPC V1 response") {
    sut(Http4sRemoteTest.okJrpcV1, Version.V1).use { frames =>
      Stream.emits[IO, ResponseFrame](frames).through(ResponseFrameTestSupport.toJson).compile.toList.flatMap { jsons =>
        IO {
          assert(jsons.nonEmpty, fail("expected a non-empty response"))
          assert(jsons.forall(_.hcursor.get[Int]("result").isRight), jsons)
          // V1 does not have a jsonrpc field but we patch bytes to inject "2.0" for compatibility
          assert(jsons.forall(_.hcursor.get[String]("jsonrpc").contains("2.0")), jsons)
          assertEquals(jsons.head.hcursor.get[Int]("id"), Right(1))
        }
      }
    }
  }

  test("sets __lobster_origin to the remote name on successful responses") {
    sut(Http4sRemoteTest.okJrpc, name = "eth-mainnet", exposeMetadata = true).use { frames =>
      Stream
        .emits[IO, ResponseFrame](frames)
        .through(encode(Shape.Single))
        .compile
        .toList
        .map(_.flatMap(_.toArray.toSeq).toArray)
        .map(new String(_, "UTF-8"))
        .flatMap { out =>
          IO {
            val json = io.circe.parser.parse(out).fold(e => fail(s"invalid JSON: $e\n$out"), identity)
            assertEquals(
              json.hcursor.downField("__metadata").get[String]("__lobster_origin"),
              Right("eth-mainnet")
            )
            // original result field still present and correct
            assertEquals(json.hcursor.get[Int]("result"), Right(42))
          }
        }
    }
  }

  test("__lobster_origin is not present when BodyEnd carries no metadata") {
    // frames produced by decode + no injectOriginMetadata pipe (metadata = None by default)
    val raw    = """{"jsonrpc":"2.0","id":1,"result":99}""".getBytes("UTF-8")
    val frames = List[ResponseFrame](ResponseFrame.BodyEnd(fs2.Chunk.array(raw), IDContext.Absent))
    Stream
      .emits[IO, ResponseFrame](frames)
      .through(encode(Shape.Single))
      .compile
      .toList
      .map(_.flatMap(_.toArray.toSeq).toArray)
      .map(new String(_, "UTF-8"))
      .flatMap { out =>
        IO {
          val json = io.circe.parser.parse(out).fold(e => fail(s"invalid JSON: $e\n$out"), identity)
          assert(json.hcursor.downField("__metadata").focus.isEmpty, s"unexpected __metadata in: $out")
          assertEquals(json.hcursor.get[Int]("result"), Right(99))
        }
      }
  }

  test("forwards rawBytes verbatim with application/json Content-Type and Rewrite clears rawBytes only on match") {
    val rawPayload = """{  "jsonrpc": "2.0", "id": 1, "method": "old_method"  }"""
    val rawBytes   = scodec.bits.ByteVector.encodeUtf8(rawPayload).toOption.get
    val port       = portNumber.getAndIncrement()

    for
      seen <- IO.ref(List.empty[(Option[org.http4s.MediaType], String)])
      routes = HttpRoutes.of[IO] { case req =>
        req.bodyText.compile.string.flatTap(body => seen.update(_ :+ (req.contentType.map(_.mediaType), body))) *>
          IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity("""{"jsonrpc":"2.0","id":1,"result":42}"""))
      }
      _ <- (Fixtures.serve(routes, port), EmberClientBuilder.default[IO].build).tupled.use { case (_, client) =>
        val remote =
          HttpRemote(client, Uri.unsafeFromString(s"http://localhost:$port"), Check.always, Version.V2, "test")
        val rewrite         = new Rewrite(remote, Map(RpcMethod("old_method") -> RpcMethod("new_method")))
        val wire            = WireRequest(RequestID.Num(1), RpcMethod("old_method"), None)
        val reqRaw          = RPCRequest(WireBody.Raw(RequestBody.single(wire), rawBytes))
        val unmappedPayload = """{  "jsonrpc": "2.0", "id": 2, "method": "other_method"  }"""
        val reqUnmapped     = RPCRequest(
          WireBody.Raw(
            RequestBody.single(WireRequest(RequestID.Num(2), RpcMethod("other_method"), None)),
            scodec.bits.ByteVector.encodeUtf8(unmappedPayload).toOption.get
          )
        )
        remote(reqRaw).compile.drain *> rewrite(reqRaw).compile.drain *> rewrite(reqUnmapped).compile.drain
      }
      recorded <- seen.get
    yield
      assertEquals(recorded.size, 3)
      // Direct HttpRemote forwards exact raw bytes with application/json
      assertEquals(recorded(0), (Some(org.http4s.MediaType.application.json), rawPayload))
      // Rewrite clears rawBytes on matched method and sends rewritten method
      assertEquals(recorded(1)._1, Some(org.http4s.MediaType.application.json))
      assert(recorded(1)._2.contains("new_method"), s"expected rewritten method, got: ${recorded(1)._2}")
      // Rewrite preserves rawBytes when no method matches
      assertEquals(
        recorded(2),
        (Some(org.http4s.MediaType.application.json), """{  "jsonrpc": "2.0", "id": 2, "method": "other_method"  }""")
      )
  }

  test("a store behind an HTTP endpoint receives a complete JSON-RPC write after routing by result") {
    import io.circe.Json
    import scala.concurrent.duration.*
    val bytes = """{"jsonrpc":"2.0","id":1,"result":{"label":"é"}}""".getBytes("UTF-8")
    val meta  = fs2.Chunk.array(""", "__metadata": {"origin":"node"}""".getBytes("UTF-8"))
    val node  = new Remote:
      override val healthCheck: Check            = Check.always
      def apply(req: RPCRequest): ResponseStream =
        ResponseStream.decode(Stream.chunk(fs2.Chunk.array(bytes)), Version.V2, Some(meta))
    for
      seen <- IO.ref(List.empty[String])
      client = org.http4s.client.Client[IO] { req =>
        Resource
          .eval(req.bodyText.compile.string.flatMap(body => seen.update(body :: _)))
          .as(Http4sResponse[IO](Status.Ok).withEntity("""{"jsonrpc":"2.0","id":1,"result":true}"""))
      }
      http  = HttpRemote(client, Uri.unsafeFromString("http://localhost:1"), Check.always, Version.V2, "test")
      store = Switch
        .param("$.result.label", Map("é" -> http), Deny, SwitchHealthMode.AlwaysEnabled)
        .fold(fail(_), identity)
      _ <- Cached.resource(node, store, 1.minute, "cache").use { cache =>
        cache(CachedTest.httpRequestOf(Fixtures.mkJrpcRequest("a", 1, Some(Json.arr())))).drain
      }
      writes <- seen.get
    yield
      assertEquals(writes.size, 1)
      val expected =
        """{"jsonrpc":"2.0","id":1,"method":"store.put","params":{"method":"a","params":[],"ttlMs":60000,"result":{"label":"é"},"metadata":{"origin":"node"}}}"""
      assertEquals(io.circe.parser.parse(writes.head), io.circe.parser.parse(expected))
  }

  test("default retries is 2 (3 total attempts on failure)") {
    val request = RPCRequest(
      body = WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("getblockcount"), None)))
    )
    for
      attempts <- IO.ref(0)
      client = org.http4s.client.Client[IO] { _ =>
        Resource.eval(attempts.update(_ + 1) *> IO.raiseError[Http4sResponse[IO]](new RuntimeException("boom")))
      }
      remote = HttpRemote(client, Uri.unsafeFromString("http://localhost:1"), Check.always, Version.V2, "test")
      _     <- remote(request).compile.drain
      count <- attempts.get
    yield assertEquals(count, 3)
  }

  test("configured retries = 0 performs 1 attempt without retrying") {
    val request = RPCRequest(
      body = WireBody.Built(RequestBody.single(WireRequest(RequestID.Num(1), RpcMethod("getblockcount"), None)))
    )
    for
      attempts <- IO.ref(0)
      client = org.http4s.client.Client[IO] { _ =>
        Resource.eval(attempts.update(_ + 1) *> IO.raiseError[Http4sResponse[IO]](new RuntimeException("boom")))
      }
      remote = HttpRemote(
        client,
        Uri.unsafeFromString("http://localhost:1"),
        Check.always,
        Version.V2,
        "test",
        retries = 0
      )
      _     <- remote(request).compile.drain
      count <- attempts.get
    yield assertEquals(count, 1)
  }

}

object Http4sRemoteTest {

  def okJrpc: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity("""{"jsonrpc":"2.0","id":1,"result":42}"""))
  }

  def okJrpcV1: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity("""{"id":1,"result":42}"""))
  }

  def notFoundRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.NotFound))
  }

  def internalServerErrorRoute: HttpRoutes[IO] = HttpRoutes.of[IO] { case _ =>
    IO.pure(Http4sResponse[IO](status = Status.InternalServerError))
  }
}
