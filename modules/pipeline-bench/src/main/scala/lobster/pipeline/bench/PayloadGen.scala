package lobster.pipeline.bench

import java.nio.charset.StandardCharsets

/**
 * Generates realistic JSON-RPC response payloads for benchmarking.
 *
 * "trace" generates blockchain call-trace responses matching the real wire format:
 *   {"jsonrpc":"2.0","id":N,"result":[<trace>, ...]}
 * where every trace entry mirrors the structure returned by eth_trace_block, with
 * realistic hex input/output lengths drawn from the actual distribution observed in
 * production (p80 ~67 bytes, p95 ~200 bytes, p99 ~1 KB of calldata).
 */
object PayloadGen:

  private val HEX = "0123456789abcdef"

  def batchResponses(count: Int, resultSize: Int, payloadType: String): Array[Byte] =
    val sb = new java.lang.StringBuilder(count * (resultSize + 120) + 2)
    sb.append('[')
    var i = 1
    while i <= count do
      if i > 1 then sb.append(',')
      sb.append("""{"jsonrpc":"2.0","id":""")
      sb.append(i)
      sb.append(""","result":""")
      payloadType match
        case "flat"  => appendFlat(sb, resultSize)
        case "trace" => appendTraceArray(sb, resultSize, seed = i * 0x9e3779b9)
        case other   => throw IllegalArgumentException(s"unknown payload type: $other")
      sb.append('}')
      i += 1
    sb.append(']')
    sb.toString.getBytes(StandardCharsets.UTF_8)

  private def appendFlat(sb: java.lang.StringBuilder, size: Int): Unit =
    sb.append('"')
    var j = 0
    while j < size do
      sb.append('x')
      j += 1
    sb.append('"')

  /**
   * Appends a JSON array of trace entries totalling approximately `targetBytes` bytes.
   */
  private def appendTraceArray(
      sb: java.lang.StringBuilder,
      targetBytes: Int,
      seed: Int
  ): Unit =
    val avgEntryBytes = 600
    val count         = math.max(1, targetBytes / avgEntryBytes)
    sb.append('[')
    var j = 0
    while j < count do
      if j > 0 then sb.append(',')
      appendTraceEntry(sb, j, seed ^ (j * 0x517cc1b7))
      j += 1
    sb.append(']')

  /**
   * Appends a single trace entry mimicking eth_trace_block wire format.
   *
   * Input calldata length follows the real production distribution:
   *   - 80 % of calls: ~67 bytes (134 hex chars) – typical ERC-20 transfer / simple call
   *   - 15 % of calls: ~200 bytes (400 hex chars) – medium ABI-encoded call
   *   - 5  % of calls: ~1 024 bytes (2 048 hex chars) – large multicall / batch
   */
  private def appendTraceEntry(
      sb: java.lang.StringBuilder,
      idx: Int,
      seed: Int
  ): Unit =
    val inputByteLen =
      if idx % 20 == 0 then 1024
      else if idx % 5 == 0 then 200
      else 67
    val outputByteLen  = (idx % 5) * 16
    val blockNum       = 24625000 + idx / 3
    val traceAddrDepth = idx  % 6

    sb.append("""{"action":{"from":"""")
    appendHexBytes(sb, 20, seed)
    sb.append("""","callType":"call","gas":"0x""")
    appendHexInt(sb, 0x10000 + (seed & 0x3ffff))
    sb.append("""","input":"""")
    appendHexBytes(sb, inputByteLen, seed + 1)
    sb.append("""","to":"""")
    appendHexBytes(sb, 20, seed + 2)
    sb.append("""","value":"0x0"},"blockHash":"""")
    appendHexBytes(sb, 32, seed + 3)
    sb.append("""","blockNumber":""")
    sb.append(blockNum)
    sb.append(""","result":{"gasUsed":"0x""")
    appendHexInt(sb, 0x1000 + (seed & 0xfff))
    sb.append("""","output":"""")
    appendHexBytes(sb, outputByteLen, seed + 4)
    sb.append(""""},"subtraces":""")
    sb.append(idx % 3)
    sb.append(""","traceAddress":[""")
    var d = 0
    while d < traceAddrDepth do
      if d > 0 then sb.append(',')
      sb.append(d % 4)
      d += 1
    sb.append("""],"transactionHash":"""")
    appendHexBytes(sb, 32, seed + 5)
    sb.append("""","transactionPosition":""")
    sb.append(idx % 64)
    sb.append(""","type":"call"}""")

  /**
   * Appends `"0x" + byteLen * 2` lowercase hex characters derived from seed.
   */
  private def appendHexBytes(
      sb: java.lang.StringBuilder,
      byteLen: Int,
      seed: Int
  ): Unit =
    sb.append("0x")
    var k   = 0
    var acc = seed
    while k < byteLen do
      acc = acc * 0x08088405 + 1
      val b = acc >>> 24
      sb.append(HEX.charAt(b >>> 4 & 0xf))
      sb.append(HEX.charAt(b & 0xf))
      k += 1

  private def appendHexInt(sb: java.lang.StringBuilder, value: Int): Unit =
    sb.append(Integer.toHexString(value))
