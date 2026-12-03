// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.kernel.Resource
import org.http4s.client.websocket.WSClient
import scala.annotation.unused
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration

object LobsterWsClient:

  def of(
      @unused ignoreInvalidCert: Boolean = false,
      @unused connectTimeout: FiniteDuration = 10.seconds
  ): Resource[IO, WSClient[IO]] =
    Resource.eval(
      IO.raiseError(new UnsupportedOperationException("WebSocket upstream client is not yet supported on Scala Native"))
    )
