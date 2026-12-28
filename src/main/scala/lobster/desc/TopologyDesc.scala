// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import org.http4s.Uri

case class FrontendRpcErrorLogDesc(method: String)

case class FrontendDesc(
    httpPath: Option[Uri.Path] = None,
    remote: RemoteDesc,
    logRpcError: Option[FrontendRpcErrorLogDesc] = None,
    wsPath: Option[Uri.Path] = None,
    exposeMetadata: Boolean = false
):
  require(httpPath.isDefined || wsPath.isDefined, "A frontend must define at least one of httpPath / wsPath")

object FrontendDesc:
  // HTTP-only convenience constructor used throughout the tests.
  def apply(httpPath: Uri.Path, remote: RemoteDesc): FrontendDesc =
    new FrontendDesc(Some(httpPath), remote)

case class TopologyDesc(
    backends: Map[String, RemoteDesc],
    frontends: Map[String, FrontendDesc]
):

  /**
   * `Cache` names used more than once. The name is part of the cache key, so it must be unique.
   */
  def duplicateCacheNames: List[String] =
    def cacheNames(desc: RemoteDesc): List[String] =
      val own = desc match
        case cache: RemoteDesc.Cache => List(cache.name)
        case _                       => Nil
      own ++ desc.children.flatMap(cacheNames)

    val names = (backends.values ++ frontends.values.map(_.remote)).toList.flatMap(cacheNames)
    names.diff(names.distinct).distinct.sorted
