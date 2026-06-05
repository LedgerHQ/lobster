// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import scala.concurrent.duration.FiniteDuration

trait Remote:
  def apply(req: HttpRequest): IO[RouteResult]
  def healthCheck: Check
  def dependencies: Map[String, Remote] = Map.empty

enum RouteResult:
  case NotFound
  case Found(response: HttpResponse)
  case Exhausted(retryAfter: Option[FiniteDuration])

  def toOption: Option[HttpResponse] = this match
    case RouteResult.NotFound     => None
    case RouteResult.Found(res)   => Some(res)
    case RouteResult.Exhausted(_) => None
