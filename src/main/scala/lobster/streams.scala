package lobster
package streams

import cats.effect.IO
import diffson.circe.*
import diffson.jsonmergepatch.JsonMergePatch
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.RaiseThrowable
import fs2.Stream
import fs2.data.json.Token
import fs2.data.json.circe.*
import io.circe.Json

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

def decode(shape: Shape): Pipe[IO, Byte, Token] =
  _.through(fs2.text.utf8.decode).through(fs2.data.json.tokens).through(unpack(shape))

def encode(shape: Shape): Pipe[IO, Token, Byte] =
  _.through(repack(shape)).through(fs2.data.json.render.compact).through(fs2.text.utf8.encode)

val patchV1toV2 = JsonMergePatch.Object(Map("jsonrpc" -> Json.fromString("2.0")))

def patchRPCVersion(version: Version): Pipe[IO, Token, Token] =
  version match
    case Version.V1 => fs2.data.json.mergepatch.patch(patchV1toV2)
    case Version.V2 => identity

def objectChunks(previousDepth: Int, tokens: Chunk[Token]): ((Int, Chunk[Token]), Option[Chunk[Token]]) =
  var depth = previousDepth
  var mark  = 0
  var idx   = 0
  while idx < tokens.size do
    val e = tokens(idx)
    if e == Token.StartObject then depth += 1
    if e == Token.EndObject then depth -= 1
    if depth == 0 then mark = idx
    idx += 1

  if depth == 0
  then ((depth, tokens.take(mark + 1)), None)
  else ((depth, tokens.drop(mark)), Some(tokens.take(mark)))

def rechunkObjects: Pipe[IO, Token, Token] =
  def go(depth: Int, tokens: Chunk[Token], stream: Stream[IO, Token]): Pull[IO, Token, Unit] =
    stream.pull.uncons.flatMap {
      case Some((head, tail)) =>
        objectChunks(depth, tokens ++ head) match
          case ((nextDepth, remaining), Some(out)) => Pull.output(out) >> go(nextDepth, remaining, tail)
          case ((nextDepth, remaining), None)      => go(nextDepth, remaining, tail)
      case None => Pull.output(tokens) >> Pull.done
    }
  tokens => go(0, Chunk.empty, tokens).stream
