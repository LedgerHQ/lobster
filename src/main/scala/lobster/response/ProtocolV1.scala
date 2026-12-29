// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.response

import fs2.Chunk
import lobster.ErrorSource
import lobster.IDContext
import lobster.ResponseFrame

private object ProtocolV1:
  private val prefix                                   = Chunk.array("{\"jsonrpc\":\"2.0\",".getBytes("UTF-8"))
  private val shift                                    = prefix.size - 1
  private def prepend(chunk: Chunk[Byte]): Chunk[Byte] = if chunk.isEmpty then chunk else prefix ++ chunk.drop(1)
  private def shiftFinal(id: IDContext.Final): IDContext.Final = id match
    case f: IDContext.Found => f.copy(from = f.from + shift, to = f.to + shift)
    case IDContext.Absent   => IDContext.Absent
  private def shiftId(id: IDContext): IDContext = id match
    case f: IDContext.Found => shiftFinal(f)
    case other              => other
  def patch(frame: ResponseFrame): ResponseFrame = frame match
    case ResponseFrame.Header(chunk, id) => ResponseFrame.Header(prepend(chunk), shiftId(id))
    case ResponseFrame.Body(chunk, id)   => ResponseFrame.Body(chunk, shiftId(id))
    case e @ ResponseFrame.ErrorHeader(chunk, err)
        if err.source == ErrorSource.Node || err.source == ErrorSource.EmptyResult =>
      e.copy(chunk = prepend(chunk))
    case end: ResponseFrame.BodyEnd => end.copy(id = shiftFinal(end.id))
    case end @ ResponseFrame.ErrorBodyEnd(_, _, err)
        if err.source == ErrorSource.Node || err.source == ErrorSource.EmptyResult =>
      end.copy(id = shiftFinal(end.id))
    case other => other
