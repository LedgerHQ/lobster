// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.loadtest

import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import fs2.io.file.Files
import fs2.io.file.Flags
import fs2.io.file.Path
import java.lang.management.ManagementFactory
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

object JvmProfileRecorder:

  private final case class Sample(
      timestampMs: Long,
      heapUsedMb: Long,
      heapCommittedMb: Long,
      heapMaxMb: Long,
      nonHeapUsedMb: Long,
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
    val cpuLoadPct = ManagementFactory.getOperatingSystemMXBean match
      case sunOs: com.sun.management.OperatingSystemMXBean => sunOs.getCpuLoad() * 100.0
      case _                                               => 0.0

    Sample(
      timestampMs = System.currentTimeMillis(),
      heapUsedMb = heap.getUsed / (1024 * 1024),
      heapCommittedMb = heap.getCommitted / (1024 * 1024),
      heapMaxMb = heap.getMax / (1024 * 1024),
      nonHeapUsedMb = mem.getNonHeapMemoryUsage.getUsed / (1024 * 1024),
      threadCount = threads.getThreadCount,
      gcCount = gcs.map(gc => gc.getCollectionCount.max(0L)).sum,
      gcTimeMs = gcs.map(gc => gc.getCollectionTime.max(0L)).sum,
      cpuLoadPct = cpuLoadPct
    )

  private val csvHeader: String =
    "scenario,timestamp_ms,heap_used_mb,heap_committed_mb,heap_max_mb,non_heap_used_mb,thread_count,gc_count,gc_time_ms,cpu_load_pct\n"

  private def toCsvLine(scenario: String, s: Sample): String =
    f"$scenario,${s.timestampMs},${s.heapUsedMb},${s.heapCommittedMb},${s.heapMaxMb},${s.nonHeapUsedMb},${s.threadCount},${s.gcCount},${s.gcTimeMs},${s.cpuLoadPct}%.2f\n"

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
    val sep       = "=" * 76
    val header    = s"=== JVM Profile: $scenario ==="
    val heapChart = renderBarChart("Heap Used", samples.map(_.heapUsedMb.toDouble), "MB")
    val cpuChart  = renderBarChart("CPU Load", samples.map(_.cpuLoadPct), "%")
    IO.println(s"\n$sep\n$header\n$sep\n\n$heapChart\n$cpuChart$sep\n")

  private def appendCsv(outputPath: Path, scenario: String, samples: Vector[Sample]): IO[Unit] =
    Files[IO]
      .exists(outputPath)
      .flatMap: exists =>
        val header  = if exists then "" else csvHeader
        val content = header + samples.map(toCsvLine(scenario, _)).mkString
        fs2.Stream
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
   */
  def record(outputPath: Path, scenario: String): Resource[IO, Unit] =
    for
      samplesRef <- Resource.eval(Ref.of[IO, Vector[Sample]](Vector.empty))
      _          <- Resource.onFinalize:
        samplesRef.get.flatMap: samples =>
          Files[IO].createDirectories(outputPath.parent.getOrElse(Path(".")), None) *>
            appendCsv(outputPath, scenario, samples) *>
            printGraph(scenario, samples)
      loop = (IO.sleep(500.millis) *> takeSample.flatMap(s => samplesRef.update(_ :+ s))).foreverM
      _ <- loop.background
    yield ()
