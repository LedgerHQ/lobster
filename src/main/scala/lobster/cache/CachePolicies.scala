// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.cache

import _root_.scribe.cats.io.*
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import io.circe.Json
import io.circe.parser
import lobster.RequestID
import lobster.desc.CacheAppliesTo
import lobster.desc.CacheDesc
import lobster.desc.CacheDriver
import lobster.desc.CacheEmptyMode
import lobster.desc.CachePolicyDesc
import lobster.desc.MemoryConnectorDesc
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration

/**
 * Applies the configured policies over the storage connectors. A response is written to every policy that
 * matches. A read asks the connectors one after the other, in the order of the policies, and the first hit wins,
 * so the fastest storage goes first. A connector that fails counts as a miss, and its failed writes are dropped.
 */
final class CachePolicies(policies: List[CachePolicies.Policy]):

  import CachePolicies.*

  /**
   * The largest response that a connector can hold: it also bounds an in-flight response that late callers can join.
   */
  val maxBytes: Long =
    policies.map(_.connector.maxBytes).maxOption.getOrElse(MemoryConnectorDesc.DefaultMaxTotalSize.bytes)

  private val readers     = policies.filter(_.desc.appliesTo != CacheAppliesTo.Set)
  private val writers     = policies.filter(_.desc.appliesTo != CacheAppliesTo.Get)
  private val readTargets = readers.map(_.connector).distinct.map(c => c -> readers.filter(_.connector eq c))

  def mayStore(key: ResponseCache.Key): Boolean = writers.exists(_.matches(key))

  def getAll(keys: List[ResponseCache.Key]): IO[Map[ResponseCache.Key, ResponseCache.Entry]] =
    readTargets.foldLeftM(Map.empty[ResponseCache.Key, ResponseCache.Entry]) { case (found, (connector, matching)) =>
      keys.filter(key => !found.contains(key) && matching.exists(_.matches(key))) match
        case Nil     => IO.pure(found)
        case missing =>
          connector
            .getAll(missing)
            .map(found ++ _)
            .handleErrorWith(err =>
              warn(
                s"[cache ${matching.head.desc.connector}] read failed: ${err.getClass.getSimpleName}: ${err.getMessage}"
              )
                .as(found)
            )
    }

  def put(
      key: ResponseCache.Key,
      bytes: Array[Byte],
      id: RequestID,
      bounds: (Int, Int),
      metadata: Option[Chunk[Byte]]
  ): IO[Unit] =
    writers.filter(p => p.matches(key) && p.acceptsSize(bytes.length)) match
      case Nil      => IO.unit
      case matching =>
        IO.delay(hasEmptyResult(bytes, bounds)).flatMap { empty =>
          matching
            .filter(_.acceptsEmptiness(empty))
            .traverse_(p => p.connector.put(key, bytes, id, bounds, p.ttl, metadata).attempt.void)
        }

object CachePolicies:

  final case class Policy(connector: ResponseCache, desc: CachePolicyDesc):

    val ttl: Option[FiniteDuration] = Option.when(desc.ttl > Duration.Zero)(desc.ttl)

    def matches(key: ResponseCache.Key): Boolean =
      desc.methods.exists(_.matches(key.method)) && {
        // Named params (an object) have no position, so a positional pattern sees them as missing.
        lazy val values = key.params.flatMap(_.asArray).getOrElse(Vector.empty)
        desc.params.zipWithIndex.forall((pattern, i) => pattern.matches(values.lift(i)))
      }

    def acceptsSize(size: Int): Boolean =
      desc.minItemSize.forall(size >= _.bytes) && desc.maxItemSize.forall(size <= _.bytes)

    def acceptsEmptiness(empty: Boolean): Boolean = desc.empty match
      case CacheEmptyMode.Ignore => !empty
      case CacheEmptyMode.Allow  => true
      case CacheEmptyMode.Only   => empty

  def of(desc: CacheDesc): Resource[IO, CachePolicies] =
    desc.connectors
      .traverse(c =>
        (c.driver match
          case CacheDriver.Memory => ResponseCache.memory(c.memory)
        ).map(c.connectorId -> _)
      )
      .map(_.toMap)
      .evalMap(connectors =>
        desc.policies
          .traverse(p =>
            connectors
              .get(p.connector)
              .map(Policy(_, p))
              .liftTo[IO](IllegalArgumentException(s"Unknown cache connector '${p.connector}'"))
          )
          .map(CachePolicies(_))
      )

  // An empty result leaves only the JSON-RPC envelope, so a larger response is not parsed.
  private val maxEnvelopeBytes = 256

  private def hasEmptyResult(bytes: Array[Byte], idBounds: (Int, Int)): Boolean =
    val (idFrom, idTo) = idBounds
    bytes.length - (idTo - idFrom) <= maxEnvelopeBytes &&
    parser
      .parse(String(bytes, "UTF-8"))
      .toOption
      .flatMap(_.hcursor.downField("result").focus)
      .exists(isEmpty)

  private def isEmpty(result: Json): Boolean =
    result.asString.exists(_.isEmpty) || result.asArray.exists(_.isEmpty) || result.asObject.exists(_.isEmpty)
