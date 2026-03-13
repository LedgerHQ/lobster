package lobster.pipeline.backend

import cats.effect.IO
import fs2.Pipe
import lobster.pipeline.backend.JsonObjectSplitter

object ResponseScanner:

  val scan: Pipe[IO, Byte, LazyResponse] =
    _.through(JsonObjectSplitter.pipe).map(ResponseMetaCodec.toLazyResponse)
