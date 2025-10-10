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
import scala.annotation.tailrec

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

def rechunkObjects[F[_]]: Pipe[F, Token, Token] =
  def process(previousDepth: Int, tokens: Chunk[Token]): ((Int, Chunk[Token]), Option[Chunk[Token]]) =
    val size = tokens.size

    @tailrec
    def loop(depth: Int, mark: Int, i: Int): (Int, Int) =
      if i < size then
        tokens(i) match
          case Token.StartObject             => loop(depth + 1, mark, i + 1)
          case Token.EndObject if depth == 1 => loop(depth - 1, i + 1, i + 1)
          case Token.EndObject               => loop(depth - 1, mark, i + 1)
          case _                             => loop(depth, mark, i + 1)
      else (depth, mark)

    val (depth, mark) = loop(previousDepth, 0, 0)

    if depth == 0
    then ((depth, tokens.take(mark)), None)
    else ((depth, tokens.drop(mark)), Some(tokens.take(mark)))

  def go(depth: Int, tokens: Chunk[Token], stream: Stream[F, Token]): Pull[F, Token, Unit] =
    stream.pull.uncons.flatMap {
      case Some((head, tail)) =>
        process(depth, tokens ++ head) match
          case ((nextDepth, remaining), Some(out)) => Pull.output(out) >> go(nextDepth, remaining, tail)
          case ((nextDepth, remaining), None)      => go(nextDepth, remaining, tail)
      case None => Pull.output(tokens) >> Pull.done
    }

  tokens => go(0, Chunk.empty, tokens).stream
