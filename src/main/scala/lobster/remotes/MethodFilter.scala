// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import cats.data.NonEmptyList
import cats.effect.IO
import fs2.Stream
import scala.util.matching.Regex

/**
 * Lets through only some methods. In `Allow` mode, the methods that match a pattern go to
 * `remote`; in `Deny` mode, the methods that match a pattern do not. A pattern is a regex that
 * matches the whole method name. A method that does not go through gets `-32601`, as from [[Deny]].
 */
final class MethodFilter private (remote: Remote, mode: MethodFilterMode, patterns: List[Regex]) extends Remote:

  // Each pattern is matched alone: joined into one regex, their group numbers and names would mix.
  private def passes(method: RpcMethod): Boolean =
    val matched = patterns.exists(_.matches(method.value))
    mode match
      case MethodFilterMode.Allow => matched
      case MethodFilterMode.Deny  => !matched

  override def apply(req: RPCRequest): Stream[IO, ResponseFrame] =
    val (passed, refused) = req.body.toList.partition(wire => passes(wire.method))
    // The refusals go first: each one is a whole object, so the objects of `remote` stay whole.
    Deny.refuse(refused) ++ (NonEmptyList.fromList(passed) match
      case None                              => Stream.empty
      case Some(_) if refused.isEmpty        => remote(req)
      case Some(wires) if wires.tail.isEmpty => remote(req.copy(body = RequestBody.single(wires.head)))
      case Some(wires)                       => remote(req.copy(body = RequestBody.multiple(wires))))

  override def healthCheck: Check = remote.healthCheck

  override def dependencies: Map[String, Remote] = Map("filtered" -> remote)

object MethodFilter:
  def apply(remote: Remote, mode: MethodFilterMode, patterns: List[String]): MethodFilter =
    new MethodFilter(remote, mode, patterns.map(_.r))
