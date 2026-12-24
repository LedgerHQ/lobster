// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import io.circe.Json

/**
 * Pattern for one positional JSON-RPC param, with the same rules as eRPC: an object matches when each of its
 * keys matches, an array matches element by element, and a text pattern sees a missing param as `""`.
 */
enum ParamPattern:
  case Text(pattern: MatchPattern)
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
