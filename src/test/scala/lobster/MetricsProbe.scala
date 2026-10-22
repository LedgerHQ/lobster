// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.IO
import org.typelevel.otel4s.metrics.Meter
import org.typelevel.otel4s.sdk.metrics.data.MetricData
import org.typelevel.otel4s.sdk.metrics.data.MetricPoints
import org.typelevel.otel4s.sdk.metrics.data.PointData
import org.typelevel.otel4s.sdk.testkit.metrics.MetricsTestkit

/**
 * Runs a test body against an in-memory OpenTelemetry SDK, then reads the recorded points back.
 * Use it to assert on instrument names, attributes, and aggregated values.
 */
object MetricsProbe:

  /**
   * One recorded point. `attributes` holds every attribute rendered as a string, and `value` holds
   * the sum for a counter or the observation count for a histogram.
   */
  final case class Point(attributes: Map[String, String], value: Long)

  /**
   * Reads the metrics recorded by `body`, which receives a live meter.
   */
  def collect[A](body: Meter[IO] => IO[A]): IO[List[MetricData]] =
    MetricsTestkit.inMemory[IO]().use { testkit =>
      for
        meter   <- testkit.meterProvider.get("test")
        _       <- body(meter)
        metrics <- testkit.collectMetrics
      yield metrics.toList
    }

  private def attributesOf(point: PointData): Map[String, String] =
    point.attributes.map(attribute => attribute.key.name -> attribute.value.toString).toMap

  /**
   * Points of the counter `name`. The value of a point is its accumulated sum.
   */
  def counterPoints(metrics: List[MetricData], name: String): List[Point] =
    metrics.filter(_.name == name).flatMap { metric =>
      metric.data match
        case sum: MetricPoints.Sum =>
          sum.points.toVector.toList.map {
            case point: PointData.LongNumber => Point(attributesOf(point), point.value)
            case point                       => sys.error(s"$name is not a long counter: $point")
          }
        case other => sys.error(s"$name is not a counter: $other")
    }

  /**
   * Points of the histogram `name`. The value of a point is the number of observations.
   */
  def gaugePoints(metrics: List[MetricData], name: String): List[Point] =
    metrics.filter(_.name == name).flatMap { metric =>
      metric.data match
        case gauge: MetricPoints.Gauge =>
          gauge.points.toVector.toList.map {
            case point: PointData.LongNumber => Point(attributesOf(point), point.value)
            case point                       => sys.error(s"$name is not a long gauge: $point")
          }
        case other => sys.error(s"$name is not a gauge: $other")
    }

  def histogramPoints(metrics: List[MetricData], name: String): List[Point] =
    metrics.filter(_.name == name).flatMap { metric =>
      metric.data match
        case histogram: MetricPoints.Histogram =>
          histogram.points.toVector.toList.map(point => Point(attributesOf(point), point.stats.fold(0L)(_.count)))
        case other => sys.error(s"$name is not a histogram: $other")
    }

  /**
   * Sum of every observation recorded by the histogram `name` for the given attributes.
   */
  def histogramSums(metrics: List[MetricData], name: String): List[(Map[String, String], Double)] =
    metrics.filter(_.name == name).flatMap { metric =>
      metric.data match
        case histogram: MetricPoints.Histogram =>
          histogram.points.toVector.toList.map(point => attributesOf(point) -> point.stats.fold(0.0)(_.sum))
        case other => sys.error(s"$name is not a histogram: $other")
    }
