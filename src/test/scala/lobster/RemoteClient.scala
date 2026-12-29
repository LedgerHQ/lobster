// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import org.http4s.Status
import scala.collection.immutable.HashSet

case class RemoteClient(remote: Remote):

  def process(req: RPCRequest): IO[CompletedResponse] =
    remote(req).testFrames
      .through(ResponseFrameTestSupport.toJson)
      .compile
      .to(HashSet)
      .map(CompletedResponse(Status.Ok, _))
