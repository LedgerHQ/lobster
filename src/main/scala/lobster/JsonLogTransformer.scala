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

    // Collect non-Throwable messages.
    // A StructuredLog is serialized as a tagged JSON string by LobsterServer and
    // deserialized here: its "message" field populates the log message and its
    // "__lobster_extra__" fields are merged flat into the top-level JSON object.
    // All other message types keep their existing behaviour.
    def parseStructuredLog(str: String): Option[(String, JsonObject)] =
      if !str.startsWith("{") then None
      else
        for
          json      <- parser.parse(str).toOption
          extraJson <- json.hcursor.get[Json]("__lobster_extra__").toOption
          extraObj  <- extraJson.asObject
          msg = json.hcursor.get[String]("message").getOrElse(str)
        yield (msg, extraObj)

    val (messages, extraFields) = record.messages
      .collect { case message: Message[_] if !message.value.isInstanceOf[Throwable] => message.value }
      .foldLeft((List.empty[Json], JsonObject.empty)) {
        case ((msgs, extra), str: String) =>
          parseStructuredLog(str) match
            case Some((msg, extraObj)) => (msgs :+ msg.asJson, extra.deepMerge(extraObj))
            case None                  => (msgs :+ str.asJson, extra)
        case ((msgs, extra), json: Json) =>
          (msgs :+ json, extra)
        case ((msgs, extra), other) =>
          (msgs :+ other.toString.asJson, extra)
      }

    val messageJson: Json = messages match {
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
