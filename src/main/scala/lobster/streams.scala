package lobster.streams
import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import io.circe.Encoder
import io.circe.syntax.*
import lobster.*
import lobster.circe.given

// Naive implementation, TODO use fs2-data
def byteStreamToResponseBody(stream: Stream[IO, Byte]): ResponseBody =
  Stream.eval(stream.compile.toVector).flatMap { bytes =>
    Stream.eval(IO.fromEither(io.circe.parser.parse(String(bytes.toArray)))).flatMap { json =>
      if json.isArray //
      then Stream.emit(json.as[List[JrpcResponse]]).rethrow.flatMap(Stream.emits)
      else Stream.emit(json.as[JrpcResponse]).rethrow.map(Stream.emit)
    }
  }

def jsonBytes[A: Encoder](a: A): Stream[IO, Byte] =
  val bytes = a.asJson.noSpaces.getBytes
  Stream.chunk(Chunk.array(bytes))

// Naive implementation, TODO use fs2-data
def responseBodyToByteStream(shape: Shape)(body: ResponseBody): Stream[IO, Byte] =
  shape match
    case Shape.Single =>
      body.head.flatMap(jsonBytes)
    case Shape.Multiple(n) =>
      body.foldMap(rpc => Seq(rpc)).flatMap(jsonBytes)
