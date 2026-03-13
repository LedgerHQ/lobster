package lobster.pipeline.frontend

import cats.effect.IO
import fs2.Chunk
import fs2.Pipe
import fs2.Stream
import lobster.Shape
import lobster.pipeline.backend.LazyResponse

trait Frontend:
  def rebuildBatch(shape: Shape): Pipe[IO, LazyResponse, Byte] =
    shape match
      case Shape.Single =>
        _.flatMap(r => Stream.emits(r.raw.toList).flatMap(Stream.chunk))
      case Shape.Multiple =>
        items =>
          val comma = Chunk.singleton(','.toByte)
          val inner = items
            .map(_.raw.toList)
            .intersperse(List(comma))
            .flatMap(chunks => Stream.emits(chunks).flatMap(Stream.chunk))
          Stream.emit('['.toByte) ++ inner ++ Stream.emit(']'.toByte)

object Frontend:
  def http(parserMode: lobster.ParserMode): HttpFrontend = HttpFrontend(parserMode)
  def ws(): WsFrontend                                   = WsFrontend()
