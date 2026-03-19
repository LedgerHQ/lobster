package lobster.pipeline.backend

import cats.data.Chain
import cats.effect.IO
import fs2.Chunk
import fs2.Pipe

object JsonObjectSplitter:

  // Stateful chunk-by-chunk FSM that splits a byte stream into
  // top-level JSON objects. Each emitted Chain[Chunk[Byte]] is a
  // sequence of zero-copy ArraySlices covering exactly one `{ … }`.

  val pipe: Pipe[IO, Byte, Chain[Chunk[Byte]]] =
    _.scanChunks(ScanState.initial) { (st, chunk) =>
      val as              = chunk.toArraySlice
      val (emitted, next) = processChunk(as, st)
      (next, Chunk.from(emitted))
    }

  private enum StringCtx:
    case Outside, Inside, Escaped

  private case class ScanState(
      ctx: StringCtx,
      depth: Int,
      pending: Chain[Chunk[Byte]]
  )

  private object ScanState:
    val initial: ScanState = ScanState(StringCtx.Outside, 0, Chain.empty)

  private def processChunk(
      as: Chunk.ArraySlice[Byte],
      st: ScanState
  ): (List[Chain[Chunk[Byte]]], ScanState) =
    import StringCtx.*
    val emitted  = List.newBuilder[Chain[Chunk[Byte]]]
    val arr      = as.values
    val base     = as.offset
    var i        = 0
    var ctx      = st.ctx
    var depth    = st.depth
    var objStart = 0
    var pending  = st.pending
    val len      = as.length

    inline def openObject(): Unit =
      depth += 1
      if depth == 1 then objStart = i

    inline def closeObject(): Unit =
      depth -= 1
      if depth == 0 then
        emitted += (pending :+ Chunk.ArraySlice(arr, base + objStart, i + 1 - objStart))
        pending = Chain.empty

    while i < len do
      (ctx, arr(base + i)) match
        case (Escaped, _)   => ctx = Inside
        case (Inside, '\\') => ctx = Escaped
        case (Inside, '"')  => ctx = Outside
        case (Inside, _)    => ()
        case (Outside, '"') => ctx = Inside
        case (Outside, '{') => openObject()
        case (Outside, '}') => closeObject()
        case (Outside, _)   => ()
      i += 1

    val nextPending =
      if depth > 0 then pending :+ Chunk.ArraySlice(arr, base + objStart, len - objStart)
      else Chain.empty

    (emitted.result(), ScanState(ctx, depth, nextPending))
