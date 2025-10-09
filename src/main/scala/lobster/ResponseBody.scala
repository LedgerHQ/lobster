package lobster

import cats.effect.IO
import fs2.Stream
import fs2.data.json.Token
import fs2.data.json.circe.*
import lobster.circe.given

enum ResponseBody:
  case Tokens(stream: Stream[IO, Token])
  case Items(stream: Stream[IO, WireResponse])

  def items: Stream[IO, WireResponse] = this match
    case Tokens(stream) => stream.through(fs2.data.json.codec.deserialize[IO, WireResponse])
    case Items(stream)  => stream

  def token: Stream[IO, Token] = this match
    case Tokens(stream) => stream
    case Items(stream)  => stream.through(fs2.data.json.codec.serialize[IO, WireResponse])
