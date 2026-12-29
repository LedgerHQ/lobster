// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import ResponseStream.raw
import ResponseStream.wrap
import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import lobster.IDContext
import lobster.RequestID
import lobster.ResponseFrame
import lobster.core.ReplayTopic
import lobster.core.Singleflight

/**
 * Keep the frame channels private. A subscriber can only consume a response with its own ID.
 */
final class ResponseFlights[K] private (flights: Singleflight[K, RequestID, ResponseFrame]):
  import ResponseFlights.*
  def run(requests: List[Singleflight.Request[K, RequestID]])(
      produce: NonEmptyList[Target] => IO[Unit]
  ): Resource[IO, List[Result]] =
    flights
      .run(requests) { jobs =>
        val targets = jobs.map(job => new Target(FlightRouter.Target(job.meta, job.writer)))
        IO.defer(produce(targets)).handleErrorWith(err => jobs.traverse_(_.writer.fail(err).attempt.void))
      }
      .map { results =>
        results.zip(requests).map {
          case (Singleflight.Result.Fill(s), _)               => Result.Fill(wrap(s))
          case (Singleflight.Result.Joined(expected, s), req) =>
            Result.Joined(wrap(s.through(rewriteId[IO](expected, req.meta))))
          case (Singleflight.Result.Bypass, _) => Result.Bypass
        }
      }

object ResponseFlights:
  enum Result:
    case Fill(response: ResponseStream)
    case Joined(response: ResponseStream)
    case Bypass

  final class Target private[response] (private[response] val target: FlightRouter.Target):
    def id: RequestID                                                                             = target.id
    def complete(bytes: Array[Byte], bounds: (Int, Int), metadata: Option[Chunk[Byte]]): IO[Unit] =
      ResponseFrame
        .withId(bytes, bounds, id, metadata)
        .toList
        .traverse_(target.writer.publish) *> target.writer.complete

  def resource[K]: Resource[IO, ResponseFlights[K]] =
    Singleflight.resource[K, RequestID, ResponseFrame](ReplayTopic.create[ResponseFrame]).map(new ResponseFlights(_))

  def route(
      targets: NonEmptyList[Target],
      upstream: ResponseStream,
      limit: Long,
      shouldStore: Boolean,
      save: (RequestID, Array[Byte], IDContext.Found, Option[Chunk[Byte]]) => IO[Unit]
  ): IO[Unit] =
    FlightRouter.route(targets.map(_.target), raw(upstream), limit, shouldStore, save)
