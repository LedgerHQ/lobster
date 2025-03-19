package lobster.http4s

import cats.effect.IO
import lobster.*
import lobster.circe.Codecs.given
import org.http4s.EntityDecoder
import org.http4s.EntityEncoder
import org.http4s.circe.*
import org.http4s.circe.jsonEncoderOf
import org.http4s.circe.jsonOf

object EntityEncoders:
  given EntityEncoder[IO, JrpcResponse]        = jsonEncoderOf[IO, JrpcResponse]
  given EntityEncoder[IO, BatchedJrpcResponse] = jsonEncoderOf[IO, BatchedJrpcResponse]
  given response: EntityEncoder[IO, BatchedJrpcResponse | JrpcResponse] =
    jsonEncoderOf[IO, BatchedJrpcResponse | JrpcResponse]
  given EntityEncoder[IO, JrpcRequest]        = jsonEncoderOf[IO, JrpcRequest]
  given EntityEncoder[IO, BatchedJrpcRequest] = jsonEncoderOf[IO, BatchedJrpcRequest]
  given request: EntityEncoder[IO, BatchedJrpcRequest | JrpcRequest] =
    jsonEncoderOf[IO, BatchedJrpcRequest | JrpcRequest]
  given EntityEncoder[IO, HttpRequest]  = jsonEncoderOf[IO, HttpRequest]
  given EntityEncoder[IO, HttpResponse] = jsonEncoderOf[IO, HttpResponse]

object EntityDecoders:
  given EntityDecoder[IO, JrpcRequest]                                 = jsonOf[IO, JrpcRequest]
  given EntityDecoder[IO, BatchedJrpcRequest]                          = jsonOf[IO, BatchedJrpcRequest]
  given response: EntityDecoder[IO, BatchedJrpcRequest | JrpcRequest]  = jsonOf[IO, BatchedJrpcRequest | JrpcRequest]
  given EntityDecoder[IO, JrpcResponse]                                = jsonOf[IO, JrpcResponse]
  given EntityDecoder[IO, BatchedJrpcResponse]                         = jsonOf[IO, BatchedJrpcResponse]
  given request: EntityDecoder[IO, BatchedJrpcResponse | JrpcResponse] = jsonOf[IO, BatchedJrpcResponse | JrpcResponse]
  given EntityDecoder[IO, HttpRequest]                                 = jsonOf[IO, HttpRequest]
  given EntityDecoder[IO, HttpResponse]                                = jsonOf[IO, HttpResponse]
