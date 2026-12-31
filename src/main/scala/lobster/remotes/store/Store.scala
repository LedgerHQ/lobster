// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster
package remotes

import fs2.Chunk
import io.circe.Json
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.StandardCharsets.UTF_8
import lobster.response.ResponseStream.Materialized

object Store:
  // A named store defines the namespace. The JSON-RPC id only matters at replay time.
  final case class Key(method: String, params: Option[Json], metadata: Map[String, String] = Map.empty)

  object Key:
    def from(call: WireRequest, metadata: Map[String, String]): Key =
      Key(call.method.value, call.params.filterNot(_.isNull), metadata)

  // Builds with the same format can read each other's entries during a rolling deployment.
  val formatVersion: Int    = 2
  private val producer      = s"${BuildInfo.version}; sha=${BuildInfo.sha}"
  private val producerBytes = producer.getBytes(UTF_8)

  sealed trait Hit:
    def response: ResponseStream.Stored
    def valid: Boolean = response.valid
    def bodySize: Int  = response.bodySize

  final case class PagedHit(response: ResponseStream.Paged) extends Hit

  final case class Entry(response: Materialized, writtenBy: String = producer) extends Hit:
    def weight: Long = bodySize.toLong + response.upstream.fold(0L)(name => 2L * name.length)

    // A slice into a batch must not keep the rest of the batch alive in memory.
    def compact: Entry =
      val compacted = response.bytes.compact
      if compacted eq response.bytes then this else copy(response = response.copy(bytes = compacted))

    /**
     * The header owns its bytes. The JSON body still shares the original chunks.
     */
    def encode: Option[Chunk[Byte]] = Entry.encode(this)

  object Entry:
    private val Magic          = 0x4c425354 // LBST
    private val FixedBytes     = 5 * Integer.BYTES
    private val MaxHeaderBytes = 64 * 1024

    def maxEncodedSize(bodyLimit: Long): Long = bodyLimit + MaxHeaderBytes

    // Big-endian: magic, format, body size, producer size, upstream size (-1 = absent).
    // The two UTF-8 strings precede a JSON object without the top-level ID.
    private def encode(entry: Entry): Option[Chunk[Byte]] =
      val response = entry.response
      val build    = if entry.writtenBy eq producer then producerBytes else entry.writtenBy.getBytes(UTF_8)
      val name     = response.upstream.map(_.getBytes(UTF_8))
      val size     = FixedBytes.toLong + build.length + name.fold(0)(_.length)
      Option.when(build.nonEmpty && size <= MaxHeaderBytes && size + entry.bodySize <= Int.MaxValue && entry.valid) {
        val header = ByteBuffer.allocate(size.toInt)
        header.putInt(Magic).putInt(formatVersion).putInt(entry.bodySize)
        header.putInt(build.length).putInt(name.fold(-1)(_.length)).put(build)
        name.foreach(bytes => header.put(bytes))
        Chunk.array(header.array()) ++ response.bytes
      }

    // Unknown formats are misses. Keep a view of the original bytes for replay.
    def decode(value: Array[Byte], bodyLimit: Long): Option[Entry] =
      header(ByteBuffer.wrap(value), bodyLimit)
        .filter(_.encodedSize == value.length)
        .map { h =>
          Entry(Materialized(Chunk.array(value, h.size, h.bodySize), h.upstream), h.build)
        }
        .filter(_.valid)

    private[remotes] final case class Header(
        size: Int,
        bodySize: Int,
        upstream: Option[String],
        build: String
    ):
      def encodedSize: Int = size + bodySize

    private[remotes] def header(input: ByteBuffer, bodyLimit: Long): Option[Header] =
      val available = input.remaining()
      if available < FixedBytes || input.getInt() != Magic || input.getInt() != formatVersion then None
      else
        val bodySize  = input.getInt()
        val buildSize = input.getInt()
        val nameSize  = input.getInt()
        val offset    = FixedBytes.toLong + buildSize + nameSize.max(0)
        if buildSize > 0 && nameSize >= -1 && offset <= MaxHeaderBytes && offset <= available && offset + bodySize <= Int.MaxValue &&
          bodySize > 2 && bodySize <= bodyLimit
        then
          val decoder = UTF_8.newDecoder()
          try
            val build = decoder.decode(input.slice(input.position(), buildSize)).toString
            val name  =
              Option.when(nameSize >= 0)(decoder.decode(input.slice(input.position() + buildSize, nameSize)).toString)
            Some(Header(offset.toInt, bodySize, name, build))
          catch case _: CharacterCodingException => None
        else None
