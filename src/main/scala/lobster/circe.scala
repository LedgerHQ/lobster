package lobster
package circe

import cats.data.NonEmptyList
import io.circe.{Decoder, DecodingFailure, Encoder}
import io.circe.generic.semiauto.deriveDecoder
import io.circe.generic.semiauto.deriveEncoder
import io.circe.syntax.*

given Encoder[RequestID] = Encoder.instance:
  case RequestID.Num(value) => value.asJson
  case RequestID.Txt(value) => value.asJson

given Decoder[RequestID] =
  val num = Decoder[Int].map(RequestID.Num.apply)
  val txt = Decoder[String].map(RequestID.Txt.apply)
  num or txt

given Encoder[WireRequest] = deriveEncoder[WireRequest].mapJson(_.deepDropNullValues)

val lenientDecoderWireRequest: Decoder[WireRequest] = deriveDecoder[WireRequest]
val strictDecoderWireRequest: Decoder[WireRequest] = Decoder.instance: cursor =>
  for
    id     <- cursor.get[RequestID]("id")
    method <- cursor.get[String]("method")
    params <- cursor.get[Option[io.circe.Json]]("params")
    jsonrpc <- cursor.get[String]("jsonrpc")
    result <- 
      if (jsonrpc == "2.0") 
        Right(WireRequest(id, method, params))
      else
        Left(DecodingFailure(s"Invalid jsonrpc version: $jsonrpc (expected 2.0)", cursor.history))
  yield result

given (using parsingRequest: ParsingRequest): Decoder[WireRequest] = parsingRequest match
  case ParsingRequest.Lenient => lenientDecoderWireRequest
  case ParsingRequest.Strict  => strictDecoderWireRequest

given Encoder[JrpcError] = deriveEncoder[JrpcError].mapJson(_.dropNullValues)
given Decoder[JrpcError] = deriveDecoder[JrpcError]

given Encoder[WireResponse] = deriveEncoder[WireResponse].mapJson(_.dropNullValues)
given Decoder[WireResponse] = deriveDecoder[WireResponse]

given Encoder[RequestBody] = Encoder.instance: body =>
  if body.shape == Shape.Single
  then body.values.head.asJson
  else body.values.asJson

given (using parsingRequest: ParsingRequest): Decoder[RequestBody] =
  val single   = Decoder[WireRequest].map(RequestBody.single)
  val multiple = Decoder[NonEmptyList[WireRequest]].map(RequestBody.multiple)
  multiple or single
