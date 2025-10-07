package lobster.streams
import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import fs2.Pull
import fs2.RaiseThrowable
import fs2.Stream
import fs2.data.json.Token
import fs2.data.json.circe.*
import fs2.data.json.jq.literals.*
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
  case EndOfStream

  override def getMessage(): String = this match
    case NotAnArray      => "Expected JSON array"
    case IncompleteArray => "Expected JSON array to end"
    case EndOfStream     => "Expected end of stream"

def stripTopLevelArray[F[_]: RaiseThrowable]: Pipe[F, Token, Token] =
  def delta(chunk: Chunk[Token], current: Int): Int =
    var level = current
    var idx   = 0
    while idx < chunk.size do
      if chunk(idx) == Token.StartArray then level += 1
      if chunk(idx) == Token.EndArray then level -= 1
      idx += 1
    level

  def init(stream: Stream[F, Token]): Pull[F, Token, Unit] =
    stream.pull.uncons.flatMap {
      case Some((chunk, rest)) =>
        if chunk(0) == Token.StartArray
        then
          val next = delta(chunk, 0)
          if next == 0 then
            if chunk(chunk.size - 1) == Token.EndArray
            then Pull.output(chunk.drop(1).dropRight(1)) >> last(rest)
            else Pull.raiseError(ExtractArrayError.IncompleteArray)
          else Pull.output(chunk.drop(1)) >> loop(rest, next)
        else Pull.raiseError(ExtractArrayError.NotAnArray)

      case None => Pull.done
    }

  def loop(stream: Stream[F, Token], level: Int): Pull[F, Token, Unit] =
    stream.pull.uncons.flatMap {
      case Some((chunk, rest)) =>
        val next = delta(chunk, level)
        if next == 0
        then
          if chunk(chunk.size - 1) == Token.EndArray
          then Pull.output(chunk.dropRight(1)) >> last(rest)
          else Pull.raiseError(ExtractArrayError.IncompleteArray)
        else Pull.output(chunk) >> loop(rest, next)
      case None => Pull.raiseError(ExtractArrayError.IncompleteArray)
    }

  def last(stream: Stream[F, Token]): Pull[F, Token, Unit] =
    stream.pull.uncons.flatMap {
      case Some(_) => Pull.raiseError(ExtractArrayError.EndOfStream)
      case None    => Pull.done
    }

  in => init(in).stream
