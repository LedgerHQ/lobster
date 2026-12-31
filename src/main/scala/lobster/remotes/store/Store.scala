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
  val formatVersion: Int    = 1
  private val producer      = s"${BuildInfo.version}; sha=${BuildInfo.sha}"
  private val producerBytes = producer.getBytes(UTF_8)

  final case class Entry(response: Materialized, writtenBy: String = producer):
    def valid: Boolean = response.valid
    def bodySize: Int  = response.bytes.size
    def weight: Long   = bodySize.toLong + response.upstream.fold(0L)(name => 2L * name.length)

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
    private val FixedBytes     = 7 * Integer.BYTES
    private val MaxHeaderBytes = 64 * 1024

    def maxEncodedSize(bodyLimit: Long): Long = bodyLimit + MaxHeaderBytes

    // Big-endian: magic, format, body size, ID start/end, producer size, upstream size (-1 = absent).
    // The two UTF-8 strings precede the unmodified JSON. ID positions are relative to that JSON.
    private def encode(entry: Entry): Option[Chunk[Byte]] =
      val response = entry.response
      val build    = if entry.writtenBy eq producer then producerBytes else entry.writtenBy.getBytes(UTF_8)
      val name     = response.upstream.map(_.getBytes(UTF_8))
      val size     = FixedBytes.toLong + build.length + name.fold(0)(_.length)
      Option.when(entry.valid && build.nonEmpty && size <= MaxHeaderBytes && size + entry.bodySize <= Int.MaxValue) {
        val header = ByteBuffer.allocate(size.toInt)
        header.putInt(Magic).putInt(formatVersion).putInt(entry.bodySize)
        header.putInt(response.bounds._1).putInt(response.bounds._2)
        header.putInt(build.length).putInt(name.fold(-1)(_.length)).put(build)
        name.foreach(bytes => header.put(bytes))
        Chunk.array(header.array()) ++ response.bytes
      }

    /**
     * Unsupported or malformed entries are misses. Never scan or copy the JSON on a hit.
     */
    def decode(value: Array[Byte], bodyLimit: Long): Option[Entry] =
      val input = ByteBuffer.wrap(value)
      if value.length < FixedBytes || input.getInt() != Magic || input.getInt() != formatVersion then None
      else
        val bodySize  = input.getInt()
        val from      = input.getInt()
        val to        = input.getInt()
        val buildSize = input.getInt()
        val nameSize  = input.getInt()
        val offset    = FixedBytes.toLong + buildSize + nameSize.max(0)
        if buildSize > 0 && nameSize >= -1 && offset <= MaxHeaderBytes && offset + bodySize == value.length &&
          bodySize <= bodyLimit && from < to && IDContext.validBounds(from, to, bodySize)
        then
          val decoder = UTF_8.newDecoder()
          try
            val build = decoder.decode(ByteBuffer.wrap(value, FixedBytes, buildSize)).toString
            val name  = Option.when(nameSize >= 0)(
              decoder.decode(ByteBuffer.wrap(value, FixedBytes + buildSize, nameSize)).toString
            )
            Some(Entry(Materialized(Chunk.array(value, offset.toInt, bodySize), (from, to), name), build))
          catch case _: CharacterCodingException => None
        else None
