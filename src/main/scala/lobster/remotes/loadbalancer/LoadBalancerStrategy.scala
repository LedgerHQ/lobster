// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.effect.IO
import fs2.Stream

/**
 * Pluggable peer selection policy backing a [[LoadBalancer]] remote.
 *
 * Implementations choose a healthy peer for each incoming request and optionally instrument its
 * execution.
 */
trait LoadBalancerStrategy:
  /**
   * All peers managed by this strategy (used to compute the pool's [[Check]]).
   */
  def remotes: Iterable[Remote]

  /**
   * Labeled dependency map for topology inspection and flowchart rendering.
   */
  def dependencies: Map[String, Remote]

  /**
   * Select a healthy peer for the next request, returning its dispatch function, or `None` if no
   * peer is currently healthy.
   */
  def select: IO[Option[RPCRequest => Stream[IO, ResponseFrame]]]
