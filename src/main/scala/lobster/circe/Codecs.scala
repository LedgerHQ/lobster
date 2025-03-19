package lobster.circe

import cats.syntax.all.*
import io.circe.Codec
import io.circe.Decoder
import io.circe.Encoder
import io.circe.Json
import io.circe.generic.semiauto.deriveCodec
import lobster.*

object Codecs:
  given Codec[JrpcRequest]  = deriveCodec[JrpcRequest]
  given Codec[JrpcResponse] = deriveCodec[JrpcResponse]
  given Codec[HttpRequest]  = deriveCodec[HttpRequest]
  given Codec[HttpResponse] = deriveCodec[HttpResponse]

  given given_request: Codec[BatchedJrpcRequest | JrpcRequest] = Codec.from(
    Decoder[BatchedJrpcRequest].widen or Decoder[JrpcRequest].widen,
    {
      case a: BatchedJrpcRequest => Encoder[BatchedJrpcRequest].apply(a)
      case a: JrpcRequest        => Encoder[JrpcRequest].apply(a)
    }
  )

  given given_response: Codec[BatchedJrpcResponse | JrpcResponse] = Codec.from(
    Decoder[BatchedJrpcResponse].widen or Decoder[JrpcResponse].widen,
    {
      case a: BatchedJrpcResponse => Encoder[BatchedJrpcResponse].apply(a)
      case a: JrpcResponse        => Encoder[JrpcResponse].apply(a)
    }
  )
