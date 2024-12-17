package lobster.circe

import io.circe.Codec
import lobster.*
import io.circe.generic.semiauto.deriveCodec

object Codecs:
  given Codec[JrpcRequest] = deriveCodec[JrpcRequest]
  given Codec[BatchedJrpcResponse] = deriveCodec[BatchedJrpcResponse]
  given Codec[JrpcResponse] = deriveCodec[JrpcResponse]
  given Codec[BatchedJrpcRequest] = deriveCodec[BatchedJrpcRequest]
  given Codec[HttpRequest] = deriveCodec[HttpRequest]
  given Codec[HttpResponse] = deriveCodec[HttpResponse]
