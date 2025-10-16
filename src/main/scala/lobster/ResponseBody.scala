package lobster

import cats.effect.IO
import fs2.Stream
import fs2.data.json.Token
import fs2.data.json.circe.*
import lobster.circe.given

enum ResponseBody:
  case Tokens(stream: Stream[IO, Token])
  case Items(stream: Stream[IO, WireResponse])
  case Merged(bodies: List[ResponseBody])

  def items: Stream[IO, WireResponse] = this match
    case Tokens(stream) => stream.through(fs2.data.json.codec.deserialize)
    case Items(stream)  => stream
    case Merged(bodies) => Stream.emits(bodies.map(_.items)).parJoinUnbounded

  def tokens(chunking: Chunking): Stream[IO, Token] = this match
    case Tokens(stream) =>
      chunking match
        case Chunking.Arbitrary => stream
        case Chunking.Objects   => stream.through(streams.rechunkObjects)

    case Items(stream) =>
      stream.through(fs2.data.json.codec.serialize)

    case Merged(bodies) =>
      Stream.emits(bodies.map(_.tokens(Chunking.Objects))).parJoinUnbounded

enum Chunking:
  case Arbitrary, Objects
