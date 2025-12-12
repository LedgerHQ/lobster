// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO

case class RemoteClient(remote: Remote):

  // Normalize the response accordingly, reproducing the behavior of the
  // LobsterServer
  val normalized = new Remote {
    override def apply(req: HttpRequest): IO[RouteResult] =
      remote(req).map:
        case RouteResult.Found(res) =>
          // may seem silly but this force the evaluation of the response body
          val body = res.body.through(LazyResponse.toWireResponses).through(LazyResponse.fromWireResponses[IO])
          RouteResult.Found(res.copy(body = body))
        case RouteResult.NotFound => RouteResult.NotFound

    override def healthCheck: IO[Boolean] = IO.pure(true)
  }

  def process(req: HttpRequest): IO[Option[CompletedResponse]] =
    normalized(req).flatMap:
      case RouteResult.NotFound   => IO.pure(None)
      case RouteResult.Found(res) => CompletedResponse.fromHttpResponse(res).map(Some(_))
