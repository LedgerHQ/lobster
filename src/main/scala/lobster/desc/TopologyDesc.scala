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
    wsPath: Option[Uri.Path] = None
):
  require(httpPath.isDefined || wsPath.isDefined, "A frontend must define at least one of httpPath / wsPath")

object FrontendDesc:
  // HTTP-only convenience constructor used throughout the tests.
  def apply(httpPath: Uri.Path, remote: RemoteDesc): FrontendDesc =
    new FrontendDesc(Some(httpPath), remote)

case class TopologyDesc(
    backends: Map[String, RemoteDesc],
    frontends: Map[String, FrontendDesc],
    stores: Map[String, StoreDesc] = Map.empty
):

  private def caches: List[RemoteDesc.Cache] =
    def collect(desc: RemoteDesc): List[RemoteDesc.Cache] =
      val children = desc.children.flatMap(collect)
      desc match
        case cache: RemoteDesc.Cache => cache :: children
        case _                       => children
    (backends.values ++ frontends.values.map(_.remote)).toList.flatMap(collect)

  def storeNames: Set[String] = caches.iterator.map(_.store).toSet

  /**
   * Duplicate `Cache` names would combine metrics from different caches.
   */
  def duplicateCacheNames: List[String] =
    val names = caches.map(_.name)
    names.diff(names.distinct).distinct.sorted
