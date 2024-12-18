package lobster.circe

import io.circe.Codec
import io.circe.generic.semiauto.deriveCodec
import lobster.*

object Codecs:
  given Codec[JrpcRequest]  = deriveCodec[JrpcRequest]
  given Codec[JrpcResponse] = deriveCodec[JrpcResponse]
  given Codec[HttpRequest]  = deriveCodec[HttpRequest]
  given Codec[HttpResponse] = deriveCodec[HttpResponse]
