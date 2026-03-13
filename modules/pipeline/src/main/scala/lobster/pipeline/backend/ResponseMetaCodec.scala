package lobster.pipeline.backend

import cats.data.Chain
import com.github.plokhotnyuk.jsoniter_scala.core.*
import fs2.Chunk
import lobster.RequestID

object ResponseMetaCodec:

  def toLazyResponse(raw: Chain[Chunk[Byte]]): LazyResponse =
    raw.uncons match
      case Some((single, rest)) if rest.isEmpty =>
        val (arr, from, to) = single match
          case s: Chunk.ArraySlice[Byte @unchecked] => (s.values, s.offset, s.offset + s.length)
          case other                                =>
            val a = other.toArray
            (a, 0, a.length)
        val m = readFromSubArray[ResponseMeta](arr, from, to)
        LazyResponse(errored = m.errored, id = m.id, raw = raw)
      case Some(_) =>
        val m = readFromStream[ResponseMeta](ChainChunkInputStream(raw))
        LazyResponse(errored = m.errored, id = m.id, raw = raw)
      case None =>
        throw IllegalStateException("empty raw in ResponseMetaCodec")

  // ── InputStream adapter for Chain[Chunk[Byte]] ─────────────────

  private class ChainChunkInputStream(chunks: Chain[Chunk[Byte]]) extends java.io.InputStream:
    private val iter             = chunks.iterator
    private var arr: Array[Byte] = Array.emptyByteArray
    private var pos: Int         = 0
    private var limit: Int       = 0

    private def advance(): Boolean =
      if iter.hasNext then
        val as = iter.next().toArraySlice
        arr = as.values
        pos = as.offset
        limit = as.offset + as.length
        true
      else false

    override def read(): Int =
      if pos >= limit && !advance() then -1
      else
        val b = arr(pos) & 0xff
        pos += 1
        b

    override def read(buf: Array[Byte], off: Int, len: Int): Int =
      if pos >= limit && !advance() then -1
      else
        val n = math.min(len, limit - pos)
        System.arraycopy(arr, pos, buf, off, n)
        pos += n
        n

  // ── Metadata codec ─────────────────────────────────────────────

  private case class ResponseMeta(id: RequestID, errored: Boolean)

  private given JsonValueCodec[ResponseMeta] with
    val nullValue: ResponseMeta = null.asInstanceOf[ResponseMeta]

    def decodeValue(in: JsonReader, default: ResponseMeta): ResponseMeta =
      var id: RequestID = RequestID.Num(0)
      var errored       = false
      var errorSeen     = false

      if !in.isNextToken('{') then in.decodeError("expected '{'")
      if !in.isNextToken('}') then
        in.rollbackToken()
        while {
          val keyLen = in.readKeyAsCharBuf()
          if in.isCharBufEqualsTo(keyLen, "id") then id = readId(in)
          else if in.isCharBufEqualsTo(keyLen, "error") then
            errorSeen = true
            errored = peekNonNull(in)
            in.skip()
          else if in.isCharBufEqualsTo(keyLen, "result") then
            if !errorSeen then errored = !peekNonNull(in)
            in.skip()
          else in.skip()
          in.isNextToken(',')
        } do ()
        if !in.isCurrentToken('}') then in.decodeError("expected '}' or ','")

      ResponseMeta(id, errored)

    def encodeValue(x: ResponseMeta, out: JsonWriter): Unit = ()

  private inline def readId(in: JsonReader): RequestID =
    val t = in.nextToken()
    in.rollbackToken()
    if t == '"' then RequestID.Txt(in.readString(null))
    else RequestID.Num(in.readInt())

  private inline def peekNonNull(in: JsonReader): Boolean =
    val t = in.nextToken()
    in.rollbackToken()
    t != 'n'
