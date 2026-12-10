// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package circe

import cats.data.NonEmptyList
import io.circe.Decoder
import io.circe.DecodingFailure
import io.circe.Encoder
import io.circe.generic.semiauto.deriveDecoder
import io.circe.generic.semiauto.deriveEncoder
import io.circe.syntax.*

given Encoder[RpcMethod] = Encoder.encodeString.contramap(_.value)
given Decoder[RpcMethod] = Decoder.decodeString.map(RpcMethod.apply)

given Encoder[RequestID] = Encoder.instance:
  case RequestID.Num(value) => value.asJson
  case RequestID.Txt(value) => value.asJson

val strictDecoderRequestID: Decoder[RequestID] = Decoder.instance { c =>
  if c.value.isString then Decoder.decodeString.map(RequestID.Txt.apply)(c)
  else if c.value.isNumber then Decoder.decodeInt.map(RequestID.Num.apply)(c)
  else Left(DecodingFailure("RequestID", c.history))
}

val legacyDecoderRequestID: Decoder[RequestID] =
  val num = Decoder[Int].map(RequestID.Num.apply)
  val txt = Decoder[String].map(RequestID.Txt.apply)
  num or txt

given (using mode: RequestIdMode = RequestIdMode.PreserveType): Decoder[RequestID] = mode match
  case RequestIdMode.PreserveType        => strictDecoderRequestID
  case RequestIdMode.CoerceNumericString => legacyDecoderRequestID

given Encoder[WireRequest] = deriveEncoder[WireRequest].mapJson(_.dropNullValues)

private def wireRequestDecoder(using Decoder[RequestID]): Decoder[WireRequest] =
  deriveDecoder[WireRequest]

private def strictWireRequestDecoder(using Decoder[RequestID]): Decoder[WireRequest] =
  deriveDecoder[WireRequest].validate(
    _.get[String]("jsonrpc").exists(_ == "2.0"),
    "Invalid jsonrpc version (expected 2.0)"
  )

val lenientDecoderWireRequest: Decoder[WireRequest] = wireRequestDecoder(using strictDecoderRequestID)
val strictDecoderWireRequest: Decoder[WireRequest]  = strictWireRequestDecoder(using strictDecoderRequestID)

private val lenientLegacyDecoderWireRequest: Decoder[WireRequest] = wireRequestDecoder(using legacyDecoderRequestID)
private val strictLegacyDecoderWireRequest: Decoder[WireRequest]  = strictWireRequestDecoder(using
  legacyDecoderRequestID
)

given (using parserMode: ParserMode, requestIdMode: RequestIdMode = RequestIdMode.PreserveType): Decoder[WireRequest] =
  (parserMode, requestIdMode) match
    case (ParserMode.Lenient, RequestIdMode.PreserveType)        => lenientDecoderWireRequest
    case (ParserMode.Strict, RequestIdMode.PreserveType)         => strictDecoderWireRequest
    case (ParserMode.Lenient, RequestIdMode.CoerceNumericString) => lenientLegacyDecoderWireRequest
    case (ParserMode.Strict, RequestIdMode.CoerceNumericString)  => strictLegacyDecoderWireRequest

given Encoder[JrpcError] = deriveEncoder[JrpcError].mapJson(_.dropNullValues)
given Decoder[JrpcError] = deriveDecoder[JrpcError]

given Encoder[RequestBody] = Encoder.instance: body =>
  if body.shape == Shape.Single
  then body.values.head.asJson
  else body.values.asJson

given (using parserMode: ParserMode, requestIdMode: RequestIdMode = RequestIdMode.PreserveType): Decoder[RequestBody] =
  val single   = Decoder[WireRequest].map(RequestBody.single)
  val multiple = Decoder[NonEmptyList[WireRequest]].map(RequestBody.multiple)
  Decoder.instance { c =>
    if c.value.isArray then multiple(c) else single(c)
  }
