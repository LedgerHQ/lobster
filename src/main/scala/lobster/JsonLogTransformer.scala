// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import io.circe.Json
import io.circe.JsonObject
import io.circe.parser
import io.circe.syntax.*
import java.time.Instant
import scribe.LogRecord
import scribe.json.ScribeJsonSupport
import scribe.message.Message
import scribe.throwable.Trace
import scribe.throwable.TraceElement

// mostly a copy-paste from https://github.com/outr/scribe/blob/master/jsonCirce/shared/src/main/scala/scribe/json/ScribeCirceJsonSupport.scala, a bit modified to have a better interface with DDG
case object JsonLogTransformer extends ScribeJsonSupport[Json]:

  def json2String(json: Json): String = json.deepDropNullValues.noSpaces

  override def logRecord2Json(record: LogRecord): Json = {
    def formatStackElem(element: TraceElement): String =
      s"at ${element.`class`}.${element.method}(${element.fileName}:${element.line})"

    def formatStackTrace(elements: List[TraceElement]): Json = {
      val stackSize = elements.length
      elements.take(20).map(formatStackElem) match
        case Nil                    => Json.Null
        case list if stackSize > 20 => (list :+ s"[${stackSize - 20} elements are not displayed]").mkString("\n").asJson
        case list                   => list.mkString("\n").asJson
    }

    def trace2Json(trace: Trace): JsonObject = JsonObject(
      "error.kind"    -> trace.className.asJson,
      "error.message" -> trace.message.asJson,
      "error.stack"   -> formatStackTrace(trace.elements.take(20))
    )

    // for now, we only log the head trace, which means if you use error("some text", err1, err2), it'll log only err1
    val headTrace: Option[Trace] = record.messages.map(_.value).collectFirst { case trace: Trace => trace }
    val error: JsonObject        = headTrace.fold(JsonObject.empty)(trace2Json)

    // StructuredLog: tagged JSON string with "extra" → merge extra fields at top level.
    def parseExtra(str: String): Option[JsonObject] =
      if !str.startsWith("{") then None
      else parser.parse(str).toOption.flatMap(_.hcursor.get[Json]("extra").toOption.flatMap(_.asObject))

    val (msgList, extraList) = record.messages.collect {
      case message: Message[_] if !message.value.isInstanceOf[Throwable] =>
        message.value match {
          case str: String =>
            parseExtra(str).fold((message.logOutput.plainText.asJson, JsonObject.empty)) { extraObj =>
              val msg = parser.parse(str).toOption.flatMap(_.hcursor.get[String]("message").toOption).getOrElse(str)
              (msg.asJson, extraObj)
            }
          case json: Json => (json, JsonObject.empty)
          case _          => (message.logOutput.plainText.asJson, JsonObject.empty)
        }
    }.unzip

    val extraFields = extraList.foldLeft(JsonObject.empty)(_.deepMerge(_))

    val messageJson: Json = msgList match {
      case Nil      => headTrace.flatMap(_.message).asJson
      case m :: Nil => m
      case list     => list.toVector.asJson
    }

    val context = record.data.map { case (key, value) =>
      value() match {
        case json: Json => key -> json
        case any        => key -> any.toString.asJson
      }
    }.toList

    val json = JsonObject(
      "timestamp"          -> Instant.ofEpochMilli(record.timeStamp).toString.asJson,
      "level"              -> record.level.name.asJson,
      "message"            -> messageJson,
      "context.class"      -> Option.unless(record.className.isBlank)(record.className).asJson,
      "logger.thread_name" -> record.thread.getName.asJson,
      "logger.method_name" -> record.methodName.fold(Json.Null)(_.asJson)
    )

    jsonExtras(record, JsonObject(context*).deepMerge(error).deepMerge(json).deepMerge(extraFields).asJson)
  }
