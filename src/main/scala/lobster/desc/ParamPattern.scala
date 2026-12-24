// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import io.circe.Json

/**
 * Pattern for one positional JSON-RPC param: a text is a regex and sees a missing param as `""`, an object matches
 * when each of its keys matches, and an array matches element by element.
 */
enum ParamPattern:
  case Text(pattern: RegexPattern)
  case Literal(value: String)
  case Arr(items: List[ParamPattern])
  case Obj(fields: Map[String, ParamPattern])

  def matches(param: Option[Json]): Boolean = this match
    case Text(pattern) => pattern.matches(ParamPattern.asText(param))
    case Literal(text) => text == ParamPattern.asText(param)
    case Arr(items)    =>
      param
        .flatMap(_.asArray)
        .exists(values => values.size == items.size && items.zip(values).forall((item, v) => item.matches(Some(v))))
    case Obj(fields) =>
      param
        .flatMap(_.asObject)
        .exists(obj => fields.forall((key, pattern) => obj(key).exists(v => pattern.matches(Some(v)))))

object ParamPattern:
  private def asText(param: Option[Json]): String =
    param.filterNot(_.isNull).fold("")(json => json.asString.getOrElse(json.noSpaces))
