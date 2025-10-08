package lobster.streams
import cats.effect.IO
import diffson.circe.*
import diffson.jsonmergepatch.JsonMergePatch
import fs2.Chunk
import fs2.Pipe
import fs2.RaiseThrowable
import fs2.Stream
import fs2.data.json.Token
import fs2.data.json.circe.*
import fs2.data.json.jq.literals.*
import io.circe.Json
import lobster.*
import lobster.circe.given

def byteStreamToResponseBody(shape: Shape): Pipe[IO, Byte, WireResponse] =
  shape match
    case Shape.Single   => decodeSimple
    case Shape.Multiple => decodeMultiple

def responseBodyToByteStream(shape: Shape): Pipe[IO, WireResponse, Byte] =
  shape match
    case Shape.Single   => encodeSimple
    case Shape.Multiple => encodeMultiple

// fs2-data implem

def encodeSimple: Pipe[IO, WireResponse, Byte] =
  items =>
    items
      .through(fs2.data.json.codec.serialize[IO, WireResponse])
      .through(fs2.data.json.render.compact[IO])
      .through(fs2.text.utf8.encode[IO])

def encodeMultiple: Pipe[IO, WireResponse, Byte] =
  items =>
    items
      .through(fs2.data.json.codec.serialize[IO, WireResponse])
      .through(fs2.data.json.wrap.asTopLevelArray[IO])
      .through(fs2.data.json.render.compact[IO])
      .through(fs2.text.utf8.encode[IO])

def decodeSimple: Pipe[IO, Byte, WireResponse] =
  bytes =>
    bytes
      .through(fs2.text.utf8.decode[IO])
      .through(fs2.data.json.tokens[IO, String])
      .through(fs2.data.json.codec.deserialize[IO, WireResponse])

def decodeMultiple: Pipe[IO, Byte, WireResponse] =
  bytes =>
    Stream.eval(fs2.data.json.jq.Compiler[IO].compile(jq".[]")).flatMap { arrayValues =>
      bytes
        .through(fs2.text.utf8.decode[IO])
        .through(fs2.data.json.tokens[IO, String])
        .through(arrayValues)
        .through(fs2.data.json.codec.deserialize[IO, WireResponse])
    }

enum ExtractArrayError extends Throwable:
  case NotAnArray
  case IncompleteArray

  override def getMessage(): String = this match
    case NotAnArray      => "Expected JSON array"
    case IncompleteArray => "Expected JSON array to end"

def stripTopLevelArray[F[_]: RaiseThrowable]: Pipe[F, Token, Token] =
  def trimPrefix(chunk: Chunk[Token]): Chunk[Token] =
    if chunk.head == Some(Token.StartArray) then chunk.drop(1) else chunk

  def trimSuffix(chunk: Chunk[Token]): Chunk[Token] =
    if chunk.last == Some(Token.EndArray) then chunk.dropRight(1) else chunk

  tokens =>
    tokens.chunks.zipWithPreviousAndNext.flatMap {
      case (None, chunk, None)       => Stream.chunk(trimPrefix(trimSuffix(chunk)))
      case (None, chunk, Some(_))    => Stream.chunk(trimPrefix(chunk))
      case (Some(_), chunk, Some(_)) => Stream.chunk(chunk)
      case (Some(_), chunk, None)    => Stream.chunk(trimSuffix(chunk))
    }

def unpack(shape: Shape): Pipe[IO, Token, Token] =
  shape match
    case Shape.Multiple => stripTopLevelArray
    case Shape.Single   => identity

def repack(shape: Shape): Pipe[IO, Token, Token] =
  shape match
    case Shape.Multiple => fs2.data.json.wrap.asTopLevelArray
    case Shape.Single   => identity

val patchV1toV2 = JsonMergePatch.Object(Map("jsonrpc" -> Json.fromString("2.0")))

def patchRPCVersion(version: Version): Pipe[IO, Token, Token] =
  version match
    case Version.V1 => fs2.data.json.mergepatch.patch(patchV1toV2)
    case Version.V2 => identity
