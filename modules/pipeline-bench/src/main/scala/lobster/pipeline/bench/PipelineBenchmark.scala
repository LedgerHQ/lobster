package lobster.pipeline.bench

import cats.data.Chain
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.fasterxml.jackson.core.JsonToken
import fs2.Chunk
import fs2.Stream
import java.util.concurrent.TimeUnit
import lobster.RequestID
import lobster.jsonrpc.scanner.JsonObjectDecoder
import lobster.jsonrpc.scanner.JsonTokenReader
import lobster.jsonrpc.scanner.NonBlockingJsonScanner
import lobster.pipeline.backend.LazyResponse
import lobster.pipeline.backend.ResponseScanner
import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.Blackhole
import scala.compiletime.uninitialized

@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
@State(Scope.Thread)
class PipelineBenchmark:

  /**
   * Encodes (batchSize, resultSize) pairs explicitly to avoid cartesian-product combinations that make no sense.
   */
  @Param(Array("1x61536", "1x4194304", "10x61536"))
  var scenario: String = uninitialized

  var batchSize: Int  = uninitialized
  var resultSize: Int = uninitialized

  /**
   * Size of each simulated NIO read buffer, matching real OS socket-buffer sizes.
   */
  @Param(Array("4096", "65536"))
  var chunkSize: Int = uninitialized

  @Param(Array("flat", "trace"))
  var payloadType: String = uninitialized

  private var chunks: List[Chunk[Byte]] = uninitialized

  @Setup(Level.Trial)
  def setup(): Unit =
    val Array(b, r) = scenario.split("x")
    batchSize = b.toInt
    resultSize = r.toInt
    val payload = PayloadGen.batchResponses(batchSize, resultSize, payloadType)
    chunks = splitIntoChunks(payload, chunkSize)

  /**
   * Slices `arr` into ByteBuffer-backed chunks, matching how NIO network reads deliver data.
   */
  private def splitIntoChunks(arr: Array[Byte], size: Int): List[Chunk[Byte]] =
    val b      = List.newBuilder[Chunk[Byte]]
    var offset = 0
    while offset < arr.length do
      val len = math.min(size, arr.length - offset)
      b += Chunk.byteBuffer(java.nio.ByteBuffer.wrap(arr, offset, len))
      offset += len
    b.result()

  private def buildStream: Stream[IO, Byte] =
    chunks.foldLeft(Stream.empty.covaryAll[IO, Byte]) { (acc, c) =>
      acc ++ Stream.chunk(c)
    }

  @Benchmark
  def fs2SplitJsoniter(bh: Blackhole): Unit =
    val results = buildStream
      .through(ResponseScanner.scan)
      .compile
      .toList
      .unsafeRunSync()
    bh.consume(results)

  @Benchmark
  def nonBlockingJacksonJsonScanner(bh: Blackhole): Unit =
    val results = buildStream
      .through(NonBlockingJsonScanner.pipe[IO, LazyResponseAcc, LazyResponse])
      .compile
      .toList
      .unsafeRunSync()
    bh.consume(results)

  @Benchmark
  def fs2DataExtractObjects(bh: Blackhole): Unit =
    val results = buildStream
      .through(lobster.streams.decode(lobster.Shape.Multiple))
      .through(lobster.streams.extractObjects[IO])
      .compile
      .toList
      .unsafeRunSync()
    bh.consume(results)

private case class LazyResponseAcc(
    id: RequestID = RequestID.Num(0),
    idSeen: Boolean = false,
    errored: Boolean = false,
    errorSeen: Boolean = false
)

private given JsonObjectDecoder[LazyResponseAcc, LazyResponse] with
  def initAccumulator(): LazyResponseAcc = LazyResponseAcc()

  def handleJsonMember(
      acc: LazyResponseAcc,
      key: String,
      valueType: JsonToken,
      valueReader: JsonTokenReader
  ): LazyResponseAcc =
    key match
      case "id" =>
        val id =
          if valueType == JsonToken.VALUE_NUMBER_INT then RequestID.Num(valueReader.readInt)
          else if valueType == JsonToken.VALUE_STRING then RequestID.Txt(valueReader.readString)
          else acc.id
        acc.copy(id = id, idSeen = true)
      case "error" =>
        acc.copy(errorSeen = true, errored = valueType != JsonToken.VALUE_NULL)
      case "result" =>
        if !acc.errorSeen then acc.copy(errored = valueType == JsonToken.VALUE_NULL)
        else acc
      case _ => acc

  def build(acc: LazyResponseAcc, rawBytes: Chain[Chunk[Byte]]): Either[fs2.data.json.JsonException, LazyResponse] =
    Right(LazyResponse(acc.errored, acc.id, rawBytes))
