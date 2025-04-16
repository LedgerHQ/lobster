package lobster.circe

import cats.data.NonEmptyList
import cats.syntax.all.*
import io.circe.Decoder
import io.circe.Encoder
import io.circe.Json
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

given [A: Decoder]: Decoder[(Shape, NonEmptyList[A])] =
  val multiple = Decoder[NonEmptyList[A]].map(values => Shape.Multiple -> values)
  val single   = Decoder[A].map(value => (Shape.Single, NonEmptyList.one(value)))
  multiple or single

given Encoder[WireRequest] = deriveEncoder[WireRequest].mapJson(_.deepDropNullValues)
given Decoder[WireRequest] = deriveDecoder[WireRequest]

given Encoder[JrpcError] = deriveEncoder[JrpcError].mapJson(_.dropNullValues)
given Decoder[JrpcError] = deriveDecoder[JrpcError]

given Encoder[WireResponse] = deriveEncoder[WireResponse].mapJson(_.dropNullValues)
given Decoder[WireResponse] = deriveDecoder[WireResponse]
