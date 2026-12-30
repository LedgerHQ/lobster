// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import fs2.Stream

// Only test doubles can produce malformed input or inspect individual output frames.
package response {
  object TestStream:
    def apply(frames: Stream[IO, ResponseFrame]): ResponseStream            = ResponseStream.wrap(frames)
    def inspect(s: ResponseStream): Stream[IO, ResponseFrame]               = ResponseStream.raw(s)
    def sync(sem: cats.effect.std.Semaphore[IO])                            = ResponseStream.synchronize(sem)
    def decode                                                              = lobster.response.streams.decode
    def encode(shape: Shape)                                                = lobster.response.streams.encode(shape)
    def rewriteId[F[_]: fs2.RaiseThrowable](from: RequestID, to: RequestID) =
      lobster.response.rewriteId[F](from, to)
}

package streams {
  export lobster.response.TestStream.decode
  export lobster.response.TestStream.encode
}

export response.TestStream
extension (s: ResponseStream)
  def testFrames: Stream[IO, ResponseFrame] = TestStream.inspect(s)
  def compile                               = s.testFrames.compile
  def take(n: Long)                         = s.testFrames.take(n)
  def chunks                                = s.testFrames.chunks
