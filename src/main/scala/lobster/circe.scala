package lobster.circe

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.circe.Codec
import io.circe.Decoder
import io.circe.Encoder
import io.circe.Json
import io.circe.generic.semiauto.deriveCodec
import io.circe.generic.semiauto.deriveDecoder
import io.circe.generic.semiauto.deriveEncoder
import lobster.*

given Codec[Id] = Codec.from(
  Decoder[Int].widen or Decoder[String].widen,
  {
    case i: Int    => Encoder[Int].apply(i)
    case s: String => Encoder[String].apply(s)
  }
)

given [A: Encoder]: Encoder[Bag[A]] = Encoder.instance {
  case Bag.Single(a)    => Encoder[A].apply(a)
  case Bag.Multiple(as) => Encoder[NonEmptyList[A]].apply(as)
}
given [A: Decoder]: Decoder[Bag[A]] = Decoder.instance { c =>
  c.as[NonEmptyList[A]].map(Bag.Multiple.apply).orElse(c.as[A].map(Bag.Single.apply))
}

given Encoder[JrpcRequest]  = deriveEncoder[JrpcRequest].mapJson(_.deepDropNullValues)
given Decoder[JrpcRequest]  = deriveDecoder[JrpcRequest]
given Encoder[JrpcResponse] = deriveEncoder[JrpcResponse].mapJson(_.dropNullValues)
given Decoder[JrpcResponse] = deriveDecoder[JrpcResponse]
given Codec[HttpRequest]    = deriveCodec[HttpRequest]
given Codec[HttpResponse]   = deriveCodec[HttpResponse]

given Codec[RequestBody] = Codec.from(
  Decoder[BatchedJrpcRequest].widen or Decoder[JrpcRequest].widen,
  {
    case a: BatchedJrpcRequest => Encoder[BatchedJrpcRequest].apply(a)
    case a: JrpcRequest        => Encoder[JrpcRequest].apply(a)
  }
)

given Codec[ResponseBody] = Codec.from(
  Decoder[BatchedJrpcResponse].widen or Decoder[JrpcResponse].widen,
  {
    case a: BatchedJrpcResponse => Encoder[BatchedJrpcResponse].apply(a)
    case a: JrpcResponse        => Encoder[JrpcResponse].apply(a)
  }
)
