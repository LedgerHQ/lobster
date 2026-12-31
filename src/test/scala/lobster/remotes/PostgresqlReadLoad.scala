// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.Deferred
import cats.effect.ExitCode
import cats.effect.IO
import cats.effect.IOApp
import cats.syntax.all.*
import java.lang.management.ManagementFactory
import java.lang.ref.Reference
import lobster.Shape
import lobster.remotes.PostgresqlReadBenchmark.*
import scala.concurrent.duration.*

/**
 * Each cell runs in a fresh JVM. The parent owns PostgreSQL, the write buffers and the original JSON.
 * RSS includes the worker runtime, warmup and GC, but excludes the database and cache population.
 */
object PostgresqlReadLoad extends IOApp:
  private[remotes] def fork(port: Int, mode: Mode, size: Int): IO[Unit] = IO.blocking {
    val timer = System.getProperty("os.name") match
      case "Mac OS X" => List("/usr/bin/time", "-l") // maximum resident set size in bytes
      case "Linux" if new java.io.File("/usr/bin/time").canExecute => List("/usr/bin/time", "-v") // KiB
      case _                                                       => Nil
    val command = timer ++ List(
      s"${System.getProperty("java.home")}/bin/java",
      "-Xms64m",
      "-Xmx768m",
      "-XX:+UseG1GC",
      "-cp",
      System.getProperty("java.class.path"),
      "lobster.remotes.PostgresqlReadLoad",
      port.toString,
      mode.name,
      size.toString
    )
    val process = new ProcessBuilder(command*).inheritIO().start()
    require(process.waitFor() == 0, s"load worker failed: ${mode.name}, $size bytes")
  }

  private val liveHeap: IO[Long] = IO.blocking {
    val memory = ManagementFactory.getMemoryMXBean
    System.gc()
    memory.getHeapMemoryUsage.getUsed
  }

  // All clients hold their current chunk until the last one reaches the same threshold. No GC in timed runs.
  private def retained(cache: Cached, mode: Mode, size: Int, threshold: Int): IO[Long] =
    for
      arrived  <- IO.ref(0)
      snapshot <- Deferred[IO, Long]
      baseline <- liveHeap
      _        <- mode.requests.parTraverse_ { request =>
        IO.ref(0L).flatMap { bytes =>
          cache(request)
            .encode(Shape.Single)
            .evalMap { part =>
              bytes.getAndUpdate(_ + part.size).flatMap { offset =>
                if offset < threshold && offset + part.size >= threshold then
                  arrived.updateAndGet(_ + 1).flatMap { n =>
                    if n == mode.requests.size then liveHeap.flatMap(used => snapshot.complete(used - baseline)).void
                    else snapshot.get.void
                  } *> IO.delay(Reference.reachabilityFence(part))
                else IO.unit
              }
            }
            .compile
            .drain *> bytes.get
            .flatMap(n => IO.raiseWhen(n != mode.expected(size))(new IllegalStateException(s"unexpected size $n")))
        }
      }
      result <- snapshot.get
    yield result

  private def runCell(cache: Cached, mode: Mode, size: Int): IO[Unit] =
    def load(repeats: Int) =
      mode.requests.parTraverse(req => measure(cache, mode, size, req).replicateA(repeats)).map(_.flatten)
    def medianLive(threshold: Int) =
      retained(cache, mode, size, threshold).timeout(30.seconds).replicateA(5).map(_.sorted.apply(2) / 1024.0)
    for
      _      <- load(6)
      before <- allocated
      start  <- IO.monotonic
      data   <- load(20)
      stop   <- IO.monotonic
      after  <- allocated
      rate = data.size * 1e9 / (stop - start).toNanos
      _       <- report("load", size, mode, data, (after - before).toDouble / data.size / 1024)
      _       <- retained(cache, mode, size, 1).timeout(30.seconds)
      first   <- medianLive(1)
      halfway <- medianLive(size / 2)
      _       <- IO.println(
        f"MEM $size%9d ${mode.name}%7s clients=${mode.requests.size} rps=$rate%.1f first_live_KiB=$first%.1f halfway_live_KiB=$halfway%.1f"
      )
    yield ()

  def run(args: List[String]): IO[ExitCode] = args match
    case List(port, name, bytes) =>
      val mode = modes.find(_.name == name).getOrElse(sys.error(name))
      client(port.toInt, mode, None).use(cache => runCell(cache, mode, bytes.toInt)).as(ExitCode.Success)
    case _ => IO.raiseError(new IllegalArgumentException("Run PostgresqlReadBenchmark to seed the database first"))
