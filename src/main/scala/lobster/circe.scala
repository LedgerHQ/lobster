package lobster.circe

import cats.data.NonEmptyList
import io.circe.Codec
import io.circe.Decoder
import io.circe.Encoder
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
  case Bag(Shape.Single, values)      => values.head.asJson
  case Bag(Shape.Multiple(_), values) => values.asJson

given [A: Decoder]: Decoder[Bag[A]] =
  val multiple = Decoder[NonEmptyList[A]].map(Bag.multiple)
  val single   = Decoder[A].map(Bag.single)
  multiple or single

given Encoder[WireRequest] = deriveEncoder[WireRequest].mapJson(_.deepDropNullValues)
given Decoder[WireRequest] = deriveDecoder[WireRequest]

given Encoder[JrpcError] = deriveEncoder[JrpcError].mapJson(_.dropNullValues)
given Decoder[JrpcError] = deriveDecoder[JrpcError]

given Encoder[WireResponse] = deriveEncoder[WireResponse].mapJson(_.dropNullValues)
given Decoder[WireResponse] = deriveDecoder[WireResponse]

given Codec[HttpRequest] = deriveCodec[HttpRequest]

given Encoder[RequestBody] = Encoder.instance: body =>
  if body.shape == Shape.Single
  then body.values.head.asJson
  else body.values.asJson

given Decoder[RequestBody] =
  val single   = Decoder[WireRequest].map(RequestBody.single)
  val multiple = Decoder[NonEmptyList[WireRequest]].map(RequestBody.multiple)
  multiple or single
