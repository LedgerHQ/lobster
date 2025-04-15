package lobster.streams
import cats.effect.IO
import fs2.Pipe
import fs2.data.json.circe.*
import fs2.data.json.jsonpath.literals.*
import io.circe.Json
import lobster.*
import lobster.circe.given

def byteStreamToResponseBody(shape: Shape): Pipe[IO, Byte, WireResponse] =
  shape match
    case Shape.Single      => decodeSimple
    case Shape.Multiple(n) => decodeMultiple

def responseBodyToByteStream(shape: Shape): Pipe[IO, WireResponse, Byte] =
  shape match
    case Shape.Single      => encodeSimple
    case Shape.Multiple(n) => encodeMultiple

// fs2-data implem

private def encodeSimple: Pipe[IO, WireResponse, Byte] =
  items =>
    items
      .through(fs2.data.json.codec.serialize[IO, WireResponse])
      .through(fs2.data.json.render.compact[IO])
      .through(fs2.text.utf8.encode[IO])

private def encodeMultiple: Pipe[IO, WireResponse, Byte] =
  items =>
    items
      .through(fs2.data.json.codec.serialize[IO, WireResponse])
      .through(fs2.data.json.wrap.asTopLevelArray[IO])
      .through(fs2.data.json.render.compact[IO])
      .through(fs2.text.utf8.encode[IO])

private def decodeSimple: Pipe[IO, Byte, WireResponse] =
  bytes =>
    bytes
      .through(fs2.text.utf8.decode[IO])
      .through(fs2.data.json.tokens[IO, String])
      .through(fs2.data.json.codec.deserialize[IO, WireResponse])

private def decodeMultiple: Pipe[IO, Byte, WireResponse] =
  val path = jsonpath"$$[*]"
  bytes =>
    bytes
      .through(fs2.text.utf8.decode[IO])
      .debug()
      .through(fs2.data.json.tokens[IO, String])
      .through(fs2.data.json.jsonpath.filter[IO].values[Json](path))
      .through(jsons => jsons.map(json => json.as[WireResponse]).rethrow)
