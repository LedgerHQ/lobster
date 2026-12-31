// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import io.circe.Json

object Store:
  // A named store defines the namespace. The JSON-RPC id only matters at replay time.
  final case class Key(method: String, params: Option[Json], metadata: Map[String, String] = Map.empty)

  object Key:
    def from(call: WireRequest, metadata: Map[String, String]): Key =
      Key(call.method.value, call.params.filterNot(_.isNull), metadata)

  final case class Entry(bytes: Array[Byte], bounds: (Int, Int), upstream: Option[String] = None):
    def valid: Boolean                        = IDContext.validBounds(bounds._1, bounds._2, bytes.length)
    def replay(id: RequestID): ResponseStream = ResponseStream.withId(id, bytes, bounds, upstream)
