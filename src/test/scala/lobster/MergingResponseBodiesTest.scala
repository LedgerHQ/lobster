package lobster

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import fs2.Pipe
import fs2.concurrent.Channel
import fs2.data.json.circe.*
import io.circe.Json
import lobster.circe.given
import munit.CatsEffectSuite
import scala.collection.immutable.HashSet
import scala.concurrent.duration.*

class MergingResponseBodiesTest extends CatsEffectSuite:

  def response(id: Int, size: Int): WireResponse = WireResponse(
    id = RequestID.Num(id),
    jsonrpc = Some("2.0"),
    result = Some(Json.obj("scream" -> Json.fromString("Aaaaaah!" * size))),
    error = None
  )

  enum Dest:
    case IntoTokens(name: String)
    case IntoItem(name: String)

    def dispatch: Pipe[IO, (WireResponse, Dest), WireResponse] =
      _.filter(_._2 == this).map(_._1)

  def testCase(tagged: List[(WireResponse, Dest)]) =
    val dests = tagged.map(_._2).distinct

    dests
      .traverse {
        case dest: Dest.IntoTokens =>
          Channel.synchronous[IO, WireResponse].map { channel =>
            val stream = channel.stream
              .through(fs2.data.json.codec.serialize)
              .chunkN(10)
              .flatMap(fs2.Stream.chunk)
              .rechunkRandomly()

            val body = ResponseBody.Tokens(stream)
            (body, dest.dispatch andThen channel.sendAll)
          }
        case dest: Dest.IntoItem =>
          Channel.synchronous[IO, WireResponse].map { channel =>
            val body = ResponseBody.Items(channel.stream)
            (body, dest.dispatch andThen channel.sendAll)
          }
      }
      .flatMap { result =>
        val (bodies, pipes) = result.unzip

        val scatter = fs2.Stream.emits(tagged).spaced(100.millis).broadcastThrough(pipes*)

        val gather = ResponseBody
          .Merged(bodies)
          .tokens(Chunking.Arbitrary)
          .through(fs2.data.json.codec.deserialize[IO, WireResponse])
          .concurrently(scatter)

        val expected = HashSet(tagged.map(_._1)*)

        gather.compile.to(HashSet).map(result => assertEquals(result, expected))
      }

  test("tokens single destination with small objects") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 1), Dest.IntoTokens("A")),
          (response(2, 1), Dest.IntoTokens("A")),
          (response(3, 1), Dest.IntoTokens("A"))
        )
      )
  }

  test("tokens single destination with large objects") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 10), Dest.IntoTokens("A")),
          (response(2, 10), Dest.IntoTokens("A")),
          (response(3, 10), Dest.IntoTokens("A"))
        )
      )
  }

  test("tokens single destination with mixed sizes") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 1), Dest.IntoTokens("A")),
          (response(2, 5), Dest.IntoTokens("A")),
          (response(3, 10), Dest.IntoTokens("A"))
        )
      )
  }

  test("items single destination with small objects") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 1), Dest.IntoItem("A")),
          (response(2, 1), Dest.IntoItem("A")),
          (response(3, 1), Dest.IntoItem("A"))
        )
      )
  }

  test("items single destination with large objects") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 10), Dest.IntoItem("A")),
          (response(2, 10), Dest.IntoItem("A")),
          (response(3, 10), Dest.IntoItem("A"))
        )
      )
  }

  test("items single destination with mixed sizes") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 1), Dest.IntoItem("A")),
          (response(2, 5), Dest.IntoItem("A")),
          (response(3, 10), Dest.IntoItem("A"))
        )
      )
  }

  test("tokens multiple destinations") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 1), Dest.IntoTokens("A")),
          (response(2, 2), Dest.IntoTokens("B")),
          (response(3, 3), Dest.IntoTokens("C")),
          (response(4, 1), Dest.IntoTokens("A")),
          (response(5, 2), Dest.IntoTokens("B")),
          (response(6, 3), Dest.IntoTokens("C"))
        )
      )
  }

  test("items multiple destinations") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 1), Dest.IntoItem("A")),
          (response(2, 2), Dest.IntoItem("B")),
          (response(3, 3), Dest.IntoItem("C")),
          (response(4, 1), Dest.IntoItem("A")),
          (response(5, 2), Dest.IntoItem("B")),
          (response(6, 3), Dest.IntoItem("C"))
        )
      )
  }

  test("mixed destinations tokens and items") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 2), Dest.IntoTokens("A")),
          (response(2, 3), Dest.IntoItem("B")),
          (response(3, 4), Dest.IntoTokens("A")),
          (response(4, 5), Dest.IntoItem("B")),
          (response(5, 6), Dest.IntoTokens("A")),
          (response(6, 7), Dest.IntoItem("B"))
        )
      )
  }

  test("mixed destinations with large responses") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 10), Dest.IntoTokens("A")),
          (response(2, 10), Dest.IntoItem("B")),
          (response(3, 10), Dest.IntoTokens("C")),
          (response(4, 10), Dest.IntoItem("A")),
          (response(5, 10), Dest.IntoTokens("B")),
          (response(6, 10), Dest.IntoItem("C"))
        )
      )
  }

  test("mixed destinations all to same name") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 3), Dest.IntoTokens("A")),
          (response(2, 4), Dest.IntoItem("A")),
          (response(3, 5), Dest.IntoTokens("A")),
          (response(4, 6), Dest.IntoItem("A"))
        )
      )
  }

  test("single response only") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 5), Dest.IntoTokens("A"))
        )
      )
  }

  test("mixed two tokens and two items destinations") {
    TestControl.executeEmbed:
      testCase(
        List(
          (response(1, 3), Dest.IntoTokens("A")),
          (response(2, 4), Dest.IntoItem("C")),
          (response(3, 5), Dest.IntoTokens("B")),
          (response(4, 6), Dest.IntoItem("D")),
          (response(5, 7), Dest.IntoTokens("A")),
          (response(6, 8), Dest.IntoItem("C")),
          (response(7, 9), Dest.IntoTokens("B")),
          (response(8, 10), Dest.IntoItem("D"))
        )
      )
  }
