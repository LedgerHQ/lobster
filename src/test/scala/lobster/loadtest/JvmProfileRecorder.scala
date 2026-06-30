// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import fs2.Stream
import fs2.io.file.Files
import fs2.io.file.Flags
import fs2.io.file.Path
import java.lang.management.ManagementFactory
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.sys.process.*

object JvmProfileRecorder:

  private final case class Sample(
      timestampMs: Long,
      heapUsedMb: Long,
      heapCommittedMb: Long,
      heapMaxMb: Long,
      nonHeapUsedMb: Long,
      youngGenUsedMb: Long,
      oldGenUsedMb: Long,
      threadCount: Int,
      gcCount: Long,
      gcTimeMs: Long,
      cpuLoadPct: Double
  )

  private def takeSample: IO[Sample] = IO.delay:
    val mem        = ManagementFactory.getMemoryMXBean
    val threads    = ManagementFactory.getThreadMXBean
    val heap       = mem.getHeapMemoryUsage
    val gcs        = ManagementFactory.getGarbageCollectorMXBeans.asScala.toList
    val pools      = ManagementFactory.getMemoryPoolMXBeans.asScala.toList
    val cpuLoadPct = ManagementFactory.getOperatingSystemMXBean match
      case sunOs: com.sun.management.OperatingSystemMXBean => sunOs.getCpuLoad() * 100.0
      case _                                               => 0.0

    // Pool name conventions vary by GC algorithm:
    //   G1GC       → "G1 Eden Space", "G1 Survivor Space", "G1 Old Gen"
    //   Parallel   → "Eden Space", "Survivor Space", "Tenured Gen"
    //   ZGC        → "ZHeap" (unified, no split — both fields will be 0)
    //   Shenandoah → "Shenandoah" (same)
    def poolSumMb(predicate: String => Boolean): Long =
      pools
        .filter(p => predicate(p.getName))
        .map(p => p.getUsage.getUsed.max(0L))
        .sum / (1024 * 1024)

    Sample(
      timestampMs = System.currentTimeMillis(),
      heapUsedMb = heap.getUsed / (1024 * 1024),
      heapCommittedMb = heap.getCommitted / (1024 * 1024),
      heapMaxMb = heap.getMax / (1024 * 1024),
      nonHeapUsedMb = mem.getNonHeapMemoryUsage.getUsed / (1024 * 1024),
      youngGenUsedMb = poolSumMb(n => n.contains("Eden") || n.contains("Survivor")),
      oldGenUsedMb = poolSumMb(n => n.contains("Old") || n.contains("Tenured")),
      threadCount = threads.getThreadCount,
      gcCount = gcs.map(gc => gc.getCollectionCount.max(0L)).sum,
      gcTimeMs = gcs.map(gc => gc.getCollectionTime.max(0L)).sum,
      cpuLoadPct = cpuLoadPct
    )

  private val csvHeader: String =
    "scenario,timestamp_ms,heap_used_mb,heap_committed_mb,heap_max_mb,non_heap_used_mb,young_gen_used_mb,old_gen_used_mb,thread_count,gc_count,gc_time_ms,cpu_load_pct\n"

  private def toCsvLine(scenario: String, s: Sample): String =
    f"$scenario,${s.timestampMs},${s.heapUsedMb},${s.heapCommittedMb},${s.heapMaxMb},${s.nonHeapUsedMb},${s.youngGenUsedMb},${s.oldGenUsedMb},${s.threadCount},${s.gcCount},${s.gcTimeMs},${s.cpuLoadPct}%.2f\n"

  /**
   * Renders a vertical bar chart from a series of doubles.
   */
  private def renderBarChart(
      label: String,
      values: Vector[Double],
      unit: String,
      width: Int = 68,
      height: Int = 7
  ): String =
    if values.isEmpty then s"  $label: no data\n"
    else
      val maxVal                 = values.max.max(1.0)
      val points: Vector[Double] =
        (0 until width)
          .map: col =>
            val from = (col.toDouble * values.length / width).toInt
            val to   = ((col + 1).toDouble * values.length / width).toInt.min(values.length)
            if from >= to then values(from.min(values.length - 1))
            else values.slice(from, to).sum / (to - from)
          .toVector

      val sb = new StringBuilder
      sb.append(s"  $label [$unit, max: ${maxVal.toInt}]\n")
      for row <- (height - 1) to 0 by -1 do
        val threshold = maxVal * row / height
        val yLabel    =
          if row == height - 1 then f"${maxVal.toInt}%4d"
          else if row == 0 then f"${0}%4d"
          else "    "
        val bar = points.map(v => if v >= threshold then "█" else " ").mkString
        sb.append(s"$yLabel │$bar\n")
      sb.append(s"     └${"─" * width}→ time\n")
      sb.toString

  private def printGraph(scenario: String, samples: Vector[Sample]): IO[Unit] =
    val sep        = "=" * 76
    val header     = s"=== JVM Profile: $scenario ==="
    val heapChart  = renderBarChart("Heap Used", samples.map(_.heapUsedMb.toDouble), "MB")
    val youngChart = renderBarChart("Young Gen (Eden+Survivor)", samples.map(_.youngGenUsedMb.toDouble), "MB")
    val oldChart   = renderBarChart("Old Gen (Tenured)", samples.map(_.oldGenUsedMb.toDouble), "MB")
    val cpuChart   = renderBarChart("CPU Load", samples.map(_.cpuLoadPct), "%")
    IO.println(s"\n$sep\n$header\n$sep\n\n$heapChart\n$youngChart\n$oldChart\n$cpuChart$sep\n")

  /**
   * Runs `jcmd GC.class_histogram` against the current JVM process.
   *
   * jcmd triggers a Full GC before building the histogram, so the result
   * reflects live objects only — i.e. what is genuinely retaining heap.
   * The full output is written to `<outputDir>/<scenario>-heap-histogram.txt`;
   * the top 100 lines are also printed to stdout for a quick overview.
   *
   * Fails silently (with a warning) if jcmd is unavailable.
   */
  private def dumpHeapHistogram(outputDir: Path, scenario: String): IO[Unit] =
    val run = IO.blocking:
      val pid = ProcessHandle.current().pid()
      Process(Seq("jcmd", pid.toString, "GC.class_histogram")).!!
    run
      .flatMap: output =>
        val histoPath = outputDir / s"$scenario-heap-histogram.txt"
        val top100    = output.linesIterator.take(102).mkString("\n")
        IO.println(s"\n--- Heap Histogram (top 100): $scenario ---\n$top100\n") *>
          Stream
            .emit(output)
            .through(fs2.text.utf8.encode)
            .through(Files[IO].writeAll(histoPath))
            .compile
            .drain
      .handleErrorWith: e =>
        IO.println(s"[warn] heap histogram unavailable for '$scenario': ${e.getMessage}")

  private def appendCsv(outputPath: Path, scenario: String, samples: Vector[Sample]): IO[Unit] =
    Files[IO]
      .exists(outputPath)
      .flatMap: exists =>
        val header  = if exists then "" else csvHeader
        val content = header + samples.map(toCsvLine(scenario, _)).mkString
        Stream
          .emit(content)
          .through(fs2.text.utf8.encode)
          .through(Files[IO].writeAll(outputPath, Flags.Append))
          .compile
          .drain

  /**
   * Runs a JVM profile recorder in the background every 500ms. On release, appends
   * samples to [outputPath] (creating the CSV header only on first write) and
   * prints an ASCII bar chart to stdout.
   *
   * Acquisition order ensures: fiber canceled → CSV appended → graph printed.
   *
   * WARNING: not safe for concurrent use. Two `record` calls sharing the same
   * [outputPath] must be used sequentially; parallel use risks a duplicate or
   * missing CSV header due to the exists-then-write check in [[appendCsv]].
   *
   * NOTE: profiling limitation — MockJsonRpcBackend instances run in the same JVM as
   * Lobster. Heap and CPU figures therefore include the mock backends' own allocations
   * (pre-computed response slices, Ember server threads, etc.). Absolute numbers cannot
   * be attributed to Lobster alone; use them for relative comparison between scenarios,
   * not as production memory estimates.
   */
  def record(outputPath: Path, scenario: String): Resource[IO, Unit] =
    val outputDir = outputPath.parent.getOrElse(Path("."))
    for
      samplesRef <- Resource.eval(Ref.of[IO, Vector[Sample]](Vector.empty))
      _          <- Resource.onFinalize:
        samplesRef.get.flatMap: samples =>
          Files[IO].createDirectories(outputDir, None) *>
            appendCsv(outputPath, scenario, samples) *>
            printGraph(scenario, samples) *>
            dumpHeapHistogram(outputDir, scenario)
      loop = (IO.sleep(500.millis) *> takeSample.flatMap(s => samplesRef.update(_ :+ s))).foreverM
      _ <- loop.background
    yield ()
