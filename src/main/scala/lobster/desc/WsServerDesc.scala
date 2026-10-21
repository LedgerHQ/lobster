// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.desc

import scala.concurrent.duration.*

/**
 * Limits of the WebSocket ingress, shared by every `wsPath` frontend.
 *
 * @param maxClients           connected WebSocket clients; a client over the limit is closed with 1013
 * @param maxInFlightPerClient requests of one client processed at the same time
 * @param outboundQueueSize    frames queued for one client before `slowClientTimeout` starts
 * @param slowClientTimeout    time a frame can wait for queue space; then the client is closed with 1008
 * @param pingInterval         interval of server pings, keeps quiet subscribers inside the idle timeout
 */
final case class WsServerDesc(
    maxClients: Int = 10_000,
    maxInFlightPerClient: Int = 64,
    outboundQueueSize: Int = 1024,
    slowClientTimeout: FiniteDuration = 10.seconds,
    pingInterval: FiniteDuration = 30.seconds
)
