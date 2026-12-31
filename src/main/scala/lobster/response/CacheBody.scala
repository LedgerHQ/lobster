// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import fs2.Chunk
import lobster.IDContext
import lobster.scanner.NonBlockingJsonScanner.CutResult
import lobster.scanner.NonBlockingJsonScanner.ResultState
import lobster.scanner.NonBlockingJsonScanner.ScanSession
import scala.annotation.tailrec
import scala.util.control.NonFatal
import tools.jackson.core.JsonToken

/**
 * Only cache fills inspect the JSON. Never persist a request ID or a position in the body.
 */
private[response] object CacheBody:
  private case class Member(from: Int, to: Int)

  def apply(bytes: Chunk[Byte], expected: IDContext.Found): Option[Chunk[Byte]] =
    if bytes.isEmpty || bytes(0) != '{' || !expected.isValidFor(bytes.size) then None
    else
      val remove  = List.newBuilder[Member]
      val scanner = ScanSession { (acc, key, token, reader, from, to) =>
        key match
          case "id" =>
            val next = streams.responseMember(acc, key, token, reader, from, to)
            if acc.id != IDContext.Absent || next.id != expected then throw ResponseStream.invalid
            remove += Member(from, to)
            next
          // The V1 adapter has already added jsonrpc:2.0. A V2 success must omit error.
          case "error" if token == JsonToken.VALUE_NULL =>
            remove += Member(from, to)
            acc
          case "error"                                           => throw ResponseStream.invalid
          case "result" if acc.resultState != ResultState.Absent => throw ResponseStream.invalid
          case _ => streams.responseMember(acc, key, token, reader, from, to)
      }
      try
        val slice = bytes.toArraySlice
        scanner.feeder.feedInput(slice.values, slice.offset, slice.offset + slice.length)
        scanner.computeCut(scanner.initialState) match
          case CutResult.Done(_, end, acc)
              if end.toInt == bytes.size && acc.id == expected && acc.resultState == ResultState.NonNull =>
            scanner.finish()
            // Removing later members first keeps earlier positions valid.
            Some(remove.result().foldRight(bytes)(without))
          case _ => None
      catch case NonFatal(_) => None

  private def without(member: Member, bytes: Chunk[Byte]): Chunk[Byte] =
    @tailrec def skip(i: Int, step: Int): Int = bytes(i) match
      case 32 | 9 | 10 | 13 => skip(i + step, step)
      case _                => i
    val before = skip(member.from - 1, -1)
    val after  = skip(member.to, 1)
    if bytes(member.from) != '"' then throw ResponseStream.invalid
    else if bytes(after) == ',' then bytes.take(member.from) ++ bytes.drop(after + 1)
    else if bytes(before) == ',' && bytes(after) == '}' then bytes.take(before) ++ bytes.drop(member.to)
    else throw ResponseStream.invalid
