// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import lobster.remotes.RateLimitInfo

trait Remote:
  def apply(req: HttpRequest): IO[RouteResult]
  def healthCheck: Check
  def dependencies: Map[String, Remote] = Map.empty

enum RouteResult:
  case NotFound
  case Found(response: HttpResponse, rateLimit: Option[RateLimitInfo] = None)
  case Exhausted(rateLimit: RateLimitInfo)

  def toOption: Option[HttpResponse] = this match
    case RouteResult.NotFound      => None
    case RouteResult.Found(res, _) => Some(res)
    case RouteResult.Exhausted(_)  => None
