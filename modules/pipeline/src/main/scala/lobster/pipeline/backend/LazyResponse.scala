package lobster.pipeline.backend

import cats.data.Chain
import fs2.Chunk
import lobster.RequestID

/** A single JSON-RPC response whose body has not been fully deserialized.
  *
  * `raw` holds the complete `{ … }` bytes as a chain of zero-copy ArraySlices from the network
  * chunks. `id` ties this response back to the original request (needed for partial-batch
  * failover).
  */
case class LazyResponse(errored: Boolean, id: RequestID, raw: Chain[Chunk[Byte]])
