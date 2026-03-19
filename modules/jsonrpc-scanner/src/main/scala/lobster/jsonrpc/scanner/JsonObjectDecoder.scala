package lobster.jsonrpc.scanner

import cats.data.Chain
import com.fasterxml.jackson.core.JsonToken
import fs2.Chunk
import fs2.data.json.JsonException

/**
 * Decodes JSON objects from a streaming asynchronous byte stream.
 *
 * @tparam S mutable accumulator holding the extracted JSON members
 * @tparam A immutable output value assembled once the object closes
 */
trait JsonObjectDecoder[S, A]:

  /**
   * Initializes a new accumulator.
   */
  def initAccumulator(): S

  /**
   * Handles a JSON member at the top level of the JSON object.
   *
   * @param acc current accumulator
   * @param key JSON key
   * @param valueType JSON token type
   * @param valueReader JSON token reader positioned at the value
   * @return updated accumulator
   */
  def handleJsonMember(acc: S, key: String, valueType: JsonToken, valueReader: JsonTokenReader): S

  /**
   * Builds the final output value from the accumulated state and the raw bytes of the JSON object.
   *
   * @param acc final state of the accumulator after all top-level members have been handled
   * @param rawBytes zero-copy byte slices covering the entire JSON object (may span multiple chunks)
   */
  def build(acc: S, rawBytes: Chain[Chunk[Byte]]): Either[JsonException, A]
