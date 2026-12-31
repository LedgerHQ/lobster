// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import fs2.Chunk
import fs2.Stream
import java.nio.ByteBuffer
import java.util.UUID
import lobster.response.ResponseStream

/**
 * The lookup key holds either an ordinary LBST entry or the first page prefixed with a generation.
 * Continuation keys have no colons, so they cannot collide with lookup keys. Never overwrite them.
 */
private[remotes] object PostgresqlPages:
  private val Magic   = 0x4c425001 // LBP, version 1
  val Prefix: Int     = 2 * Integer.BYTES + 2 * java.lang.Long.BYTES
  private val MinPage = 128 * 1024

  final case class Row(key: String, value: Array[Byte])
  final case class Write(head: Row, tail: List[Row])
  final case class Lookup(size: Int, hit: Option[Store.Hit])

  private def pageKey(generation: UUID, index: Int): String = s"$generation/$index"

  def overhead(bodySize: Int, pageBytes: Int): Long =
    if bodySize <= pageBytes then 0L
    else Prefix + 2L * (36 + 1 + 3) * ((bodySize - 1) / pageBytes) // UUID, slash, up to 511 continuation pages

  def split(key: String, encoded: Chunk[Byte], bodySize: Int, pageBytes: Int): Write =
    require(pageBytes >= MinPage)
    if bodySize <= pageBytes then Write(Row(key, encoded.toArray), Nil)
    else
      val generation = UUID.randomUUID()
      val firstSize  = encoded.size - bodySize + pageBytes
      val head       = ByteBuffer.allocate(Prefix + firstSize)
      head
        .putInt(Magic)
        .putInt(pageBytes)
        .putLong(generation.getMostSignificantBits)
        .putLong(generation.getLeastSignificantBits)
      val (first, rest) = encoded.splitAt(firstSize)
      first.copyToArray(head.array(), Prefix)
      val tail = List.unfold((rest, 1)) { (remaining, index) =>
        Option.when(remaining.nonEmpty) {
          val (page, next) = remaining.splitAt(pageBytes)
          (Row(pageKey(generation, index), page.toArray), (next, index + 1))
        }
      }
      Write(Row(key, head.array()), tail)

  def lookup(value: Array[Byte], bodyLimit: Long, maxBytes: Long)(read: (String, Int) => IO[Chunk[Byte]]): Lookup =
    val input = ByteBuffer.wrap(value)
    if value.length <= Prefix || input.getInt() != Magic then Lookup(value.length, Store.Entry.decode(value, bodyLimit))
    else
      val pageBytes  = input.getInt()
      val generation = new UUID(input.getLong(), input.getLong())
      val header     = Store.Entry.header(input, bodyLimit).filter { h =>
        pageBytes >= MinPage && pageBytes == value.length - Prefix - h.size && h.bodySize > pageBytes && h.encodedSize <= maxBytes
      }
      header.fold(Lookup(value.length, None)) { h =>
        val first = Chunk.array(value, Prefix + h.size, pageBytes)
        val count = (h.bodySize - 1) / pageBytes + 1
        val tail  = Stream.range(1, count).covary[IO].evalMap { index =>
          read(pageKey(generation, index), pageBytes.min(h.bodySize - index * pageBytes))
        }
        val response = ResponseStream.Paged(h.bodySize, h.upstream, Stream.emit(first) ++ tail)
        Lookup(h.encodedSize, Option.when(first(0) == '{')(Store.PagedHit(response)))
      }
