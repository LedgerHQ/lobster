// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import cats.effect.SyncIO
import cats.effect.kernel.Resource
import fs2.Chunk
import fs2.Pull
import fs2.Stream
import java.util.concurrent.atomic.AtomicBoolean
import org.http4s.EntityEncoder
import org.http4s.Request
import org.http4s.Response
import org.http4s.Status
import org.typelevel.vault.Key

/**
 * Defers committing `HTTP 200 OK` headers until an fs2 response stream produces its first chunk,
 * while keeping upstream fs2 scopes (such as HTTP client connection permits) open until the
 * response body finishes or fails to write.
 *
 * Why this exists:
 *  - In http4s, returning `Response(Status.Ok).withEntity(stream)` flushes `200 OK` +
 *    `Transfer-Encoding: chunked` immediately before the upstream has produced any bytes. If a
 *    front proxy times out while waiting, it cannot return a 504 and closes an empty 200 instead.
 *    See: https://github.com/http4s/http4s/issues/2731
 *  - Peeking the first chunk via `uncons1` + `streamNoScope.compile.resource.lastOrError` is the
 *    standard fs2 pattern recommended by fs2 maintainers.
 *    See: https://github.com/typelevel/fs2/discussions/3057
 *  - Because http4s `HttpRoutes` returns `IO[Response[IO]]` rather than `Resource[IO, Response[IO]]`,
 *    scope release is attached to the body stream (like http4s's `Client.toHttpApp`) and also to
 *    `ReleaseScopeKey` so Ember's `withOnWriteFailure` releases the scope if writing headers fails
 *    before `body` is pulled. Unlike `lhns/http4s-proxy`'s `ProxyApp` (which spawns a supervised
 *    fiber per request to reclaim abandoned responses), this avoids per-request fiber overhead on
 *    the hot path, assuming callers wire `onWriteFailure` and do not wrap routes in middleware
 *    that discards an already-built `Response` (e.g. `Timeout`).
 *    See:
 *      - https://github.com/http4s/http4s/blob/series/0.23/client/shared/src/main/scala/org/http4s/client/DefaultClient.scala
 *      - https://github.com/lhns/http4s-proxy/blob/main/core/src/main/scala/de/lhns/http4s/proxy/ProxyApp.scala
 */
object DeferredResponse:

  private[lobster] val ReleaseScopeKey: Key[Resource.ExitCase => IO[Unit]] =
    Key.newKey[SyncIO, Resource.ExitCase => IO[Unit]].unsafeRunSync()

  /**
   * Pass to `EmberServerBuilder.withOnWriteFailure` so header write failures release the scope.
   */
  val onWriteFailure: (Option[Request[IO]], Response[IO], Throwable) => IO[Unit] =
    (_, resp, err) => resp.attributes.lookup(ReleaseScopeKey).fold(IO.unit)(_(Resource.ExitCase.Errored(err)))

  /**
   * Pulls the first chunk of `stream` and returns `(remainingStream, releaseOnce)`.
   *
   * Note: because `tail` runs under Ember's root scope while child scopes opened during `uncons1`
   * belong to the `compile.resource` root scope, any intermediate `CloseScope` for those initial
   * child scopes is deferred until the returned stream finalizes (single release, no double-close).
   */
  private[lobster] def pullFirstChunk(
      stream: Stream[IO, Chunk[Byte]]
  ): IO[(Stream[IO, Chunk[Byte]], Resource.ExitCase => IO[Unit])] =
    IO.uncancelable { poll =>
      poll(
        stream.pull.uncons1
          .flatMap(Pull.output1)
          .streamNoScope
          .compile
          .resource
          .lastOrError
          .allocatedCase // scalafix:ok DisableSyntax.NoRawAllocated
      ).flatMap {
        case (None, release) =>
          release(Resource.ExitCase.Succeeded).as((Stream.empty, _ => IO.unit))
        case (Some((head, tail)), release) =>
          val released                                   = new AtomicBoolean(false)
          val releaseOnce: Resource.ExitCase => IO[Unit] =
            ec => IO.uncancelable(_ => IO.defer(if released.compareAndSet(false, true) then release(ec) else IO.unit))
          IO.pure(((Stream.emit(head) ++ tail).onFinalizeCase(releaseOnce), releaseOnce))
      }
    }

  /**
   * Defers returning `200 OK` until the first chunk is ready and attaches `ReleaseScopeKey` so
   * `EmberServerBuilder.withOnWriteFailure(DeferredResponse.onWriteFailure)` releases the upstream
   * scope if writing headers fails before `body` is pulled.
   */
  def ok(
      stream: Stream[IO, Chunk[Byte]]
  )(using EntityEncoder[IO, Stream[IO, Chunk[Byte]]]): IO[Response[IO]] =
    pullFirstChunk(stream).map { (deferredBody, releaseOnce) =>
      Response[IO](Status.Ok)
        .withEntity(deferredBody)
        .withAttribute(ReleaseScopeKey, releaseOnce)
    }
