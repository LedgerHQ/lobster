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
import io.circe.syntax.*
import lobster.*

given Encoder[RequestID] = Encoder.instance:
  case RequestID.Num(value) => value.asJson
  case RequestID.Txt(value) => value.asJson

given Decoder[RequestID] =
  val num = Decoder[Int].map(RequestID.Num.apply)
  val txt = Decoder[String].map(RequestID.Txt.apply)
  num or txt

given [A: Encoder]: Encoder[Bag[A]] = Encoder.instance:
  case Bag.Single(a)    => a.asJson
  case Bag.Multiple(as) => as.asJson

given [A: Decoder]: Decoder[Bag[A]] =
  val multiple = Decoder[NonEmptyList[A]].map(Bag.Multiple.apply)
  val single   = Decoder[A].map(Bag.Single.apply)
  multiple or single

given Encoder[JrpcRequest] = deriveEncoder[JrpcRequest].mapJson(_.deepDropNullValues)
given Decoder[JrpcRequest] = deriveDecoder[JrpcRequest]

given Encoder[JrpcError] = deriveEncoder[JrpcError].mapJson(_.dropNullValues)
given Decoder[JrpcError] = deriveDecoder[JrpcError]

given Encoder[JrpcResponse] = deriveEncoder[JrpcResponse].mapJson(_.dropNullValues)
given Decoder[JrpcResponse] = deriveDecoder[JrpcResponse]

given Codec[HttpRequest]  = deriveCodec[HttpRequest]
given Codec[HttpResponse] = deriveCodec[HttpResponse]
