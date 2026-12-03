// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.*
import java.lang.management.ManagementFactory
import org.typelevel.otel4s.metrics.Meter

private[lobster] object PlatformMetrics:
  def runtimeMetrics(meter: Meter[IO]): Resource[IO, Unit] =
    val memory = ManagementFactory.getMemoryMXBean
    val os     = ManagementFactory.getOperatingSystemMXBean
      .asInstanceOf[com.sun.management.OperatingSystemMXBean]
    for
      _ <- meter
        .observableGauge[Long]("jvm.memory.heap.used")
        .withDescription("JVM heap memory used")
        .withUnit("By")
        .createWithCallback: obs =>
          IO.delay(memory.getHeapMemoryUsage.getUsed).flatMap(obs.record(_))
      _ <- meter
        .observableGauge[Double]("jvm.cpu.recent_utilization")
        .withDescription("Recent CPU utilization for the JVM process")
        .withUnit("1")
        .createWithCallback: obs =>
          IO.delay(os.getProcessCpuLoad).flatMap(obs.record(_))
    yield ()
