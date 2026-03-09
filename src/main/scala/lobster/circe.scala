// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package circe

import cats.data.NonEmptyList
import io.circe.Decoder
import io.circe.Encoder
import io.circe.generic.semiauto.deriveDecoder
import io.circe.generic.semiauto.deriveEncoder
import io.circe.syntax.*

given Encoder[RpcMethod] = Encoder.encodeString.contramap(_.value)
given Decoder[RpcMethod] = Decoder.decodeString.map(RpcMethod.apply)

given Encoder[RequestID] = Encoder.instance:
  case RequestID.Num(value) => value.asJson
  case RequestID.Txt(value) => value.asJson

given Decoder[RequestID] =
  val num = Decoder[Int].map(RequestID.Num.apply)
  val txt = Decoder[String].map(RequestID.Txt.apply)
  num or txt

given Encoder[WireRequest] = deriveEncoder[WireRequest].mapJson(_.deepDropNullValues)

val lenientDecoderWireRequest: Decoder[WireRequest] = deriveDecoder[WireRequest]
val strictDecoderWireRequest: Decoder[WireRequest]  = deriveDecoder[WireRequest]
  .validate(
    _.get[String]("jsonrpc").exists(_ == "2.0"),
    "Invalid jsonrpc version (expected 2.0)"
  )

given (using parserMode: ParserMode): Decoder[WireRequest] = parserMode match
  case ParserMode.Lenient => lenientDecoderWireRequest
  case ParserMode.Strict  => strictDecoderWireRequest

given Encoder[JrpcError] = deriveEncoder[JrpcError].mapJson(_.dropNullValues)
given Decoder[JrpcError] = deriveDecoder[JrpcError]

given Encoder[WireResponse] = deriveEncoder[WireResponse].mapJson(_.dropNullValues)
given Decoder[WireResponse] = deriveDecoder[WireResponse]

given Encoder[RequestBody] = Encoder.instance: body =>
  if body.shape == Shape.Single
  then body.values.head.asJson
  else body.values.asJson

given (using parserMode: ParserMode): Decoder[RequestBody] =
  val single   = Decoder[WireRequest].map(RequestBody.single)
  val multiple = Decoder[NonEmptyList[WireRequest]].map(RequestBody.multiple)
  multiple or single
