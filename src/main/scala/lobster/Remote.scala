// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO

trait Remote:
  def apply(req: HttpRequest): IO[RouteResult]
  def healthCheck: IO[Boolean]
  def dependencies: Map[String, Remote] = Map.empty

enum RouteResult:
  case NotFound
  case Found(response: HttpResponse)

  def toOption: Option[HttpResponse] = this match
    case RouteResult.NotFound   => None
    case RouteResult.Found(res) => Some(res)
