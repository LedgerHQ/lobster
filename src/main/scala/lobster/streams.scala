package lobster.streams
import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import fs2.Stream
import io.circe.Encoder
import io.circe.syntax.*
import lobster.*
import lobster.circe.given

// Naive implementation, TODO use fs2-data
def byteStreamToResponseBody: Pipe[IO, Byte, JrpcResponse] = stream =>
  Stream.eval(stream.compile.toVector).flatMap { bytes =>
    Stream.eval(IO.fromEither(io.circe.parser.parse(String(bytes.toArray)))).flatMap { json =>
      if json.isArray //
      then Stream.eval(IO.fromEither(json.as[List[JrpcResponse]])).flatMap(Stream.emits)
      else Stream.eval(IO.fromEither(json.as[JrpcResponse])).flatMap(Stream.emit)
    }
  }

def jsonBytes[A: Encoder](a: A): Stream[IO, Byte] =
  val bytes = a.asJson.noSpaces.getBytes
  Stream.chunk(Chunk.array(bytes))

// Naive implementation, TODO use fs2-data
def responseBodyToByteStream(shape: Shape): Pipe[IO, JrpcResponse, Byte] = responses =>
  shape match
    case Shape.Single =>
      responses.head.flatMap(jsonBytes)
    case Shape.Multiple(n) =>
      responses.foldMap(rpc => Seq(rpc)).flatMap(jsonBytes)
