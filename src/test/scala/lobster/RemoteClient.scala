// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO

case class RemoteClient(remote: Remote):

  def process(req: HttpRequest): IO[Option[CompletedResponse]] =
    remote(req).flatMap:
      case RouteResult.NotFound      => IO.pure(None)
      case RouteResult.Exhausted(_)  => IO.pure(None)
      case RouteResult.Found(res, _) => CompletedResponse.fromHttpResponse(res).map(Some(_))
