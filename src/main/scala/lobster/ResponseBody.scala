package lobster

import cats.effect.IO
import fs2.Stream
import fs2.data.json.Token
import fs2.data.json.circe.*
import lobster.circe.given

enum ResponseBody:
  case Tokens(shape: Shape, stream: fs2.Stream[IO, Token])
  case Items(shape: Shape, stream: fs2.Stream[IO, WireResponse])

  def items: fs2.Stream[IO, WireResponse] = this match
    case body: Tokens =>
      val unpack: fs2.Pipe[IO, Token, Token] = body.shape match
        case Shape.Single   => identity
        case Shape.Multiple => streams.stripTopLevelArray[IO]

      body.stream
        .through(unpack)
        .through(fs2.data.json.codec.deserialize[IO, WireResponse])

    case body: Items => body.stream

  def token: fs2.Stream[IO, Token] = this match
    case body: Tokens => body.stream
    case body: Items =>
      val repack: fs2.Pipe[IO, Token, Token] = body.shape match
        case Shape.Single   => identity
        case Shape.Multiple => fs2.data.json.wrap.asTopLevelArray[IO]

      body.stream
        .through(fs2.data.json.codec.serialize[IO, WireResponse])
        .through(repack)
