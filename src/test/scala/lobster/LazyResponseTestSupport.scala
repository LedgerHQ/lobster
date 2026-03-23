// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import fs2.Chunk
import fs2.Pipe
import fs2.RaiseThrowable
import fs2.Stream
import io.circe.Json
import io.circe.parser

/**
 * Test-only utilities for decoding [[LazyResponse]] objects back to structured types.
 *
 * These methods allocate and should never be used in the main forwarding pipeline.
 */
object LazyResponseTestSupport:

  /**
   * Parses each [[LazyResponse]] raw bytes to [[io.circe.Json]].
   * Only use this in tests for assertion purposes.
   */
  def toJson[F[_]: RaiseThrowable]: Pipe[F, LazyResponse, Json] =
    _.flatMap { response =>
      val is     = ChainInputStream(response.raw)
      val result = parser.parse(new String(is.readAllBytes(), "UTF-8"))
      result match
        case Right(json) => Stream.emit(json)
        case Left(err)   => Stream.raiseError[F](err)
    }

  /**
   * A minimal [[java.io.InputStream]] backed by a [[cats.data.Chain]] of [[Chunk]]s.
   * Iterates through chunks in order without extra allocation.
   */
  private[lobster] final class ChainInputStream(raw: cats.data.Chain[Chunk[Byte]]) extends java.io.InputStream:
    private val chunks  = raw.iterator
    private var current = Array.empty[Byte]
    private var pos     = 0

    private def advance(): Boolean =
      if chunks.hasNext then
        current = chunks.next().toArray
        pos = 0
        true
      else false

    override def read(): Int =
      while pos >= current.length do if !advance() then return -1
      val b = current(pos) & 0xff
      pos += 1
      b

    override def read(buf: Array[Byte], off: Int, len: Int): Int =
      if len == 0 then return 0
      while pos >= current.length do if !advance() then return -1
      val n = math.min(len, current.length - pos)
      System.arraycopy(current, pos, buf, off, n)
      pos += n
      n
