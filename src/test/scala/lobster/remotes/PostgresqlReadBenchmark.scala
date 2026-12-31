// SPDX-FileCopyrightText: 2026 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster.remotes

import cats.effect.IO
import cats.effect.IOApp
import cats.effect.Resource
import cats.syntax.all.*
import fs2.Chunk
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import lobster.*
import lobster.desc.StoreStrategyDesc
import lobster.postgresql.PostgresUri
import scala.concurrent.duration.*
import scala.util.Random
import scala.util.Using

/**
 * sbt 'Test/runMain lobster.remotes.PostgresqlReadBenchmark'
 * Warm, local hits through Cached and the HTTP body encoder. No network client or upstream fallback.
 */
object PostgresqlReadBenchmark extends IOApp.Simple:
  private[remotes] final case class Mode(name: String, pageBytes: Int, id: Int):
    val requests                   = keys.map(k => CachedTest.httpRequestOf(Fixtures.mkJrpcRequest(k.method, id)))
    def expected(bytes: Int): Long = bytes.toLong + s""""id":$id,""".length

  private val samples        = 30
  private val warmups        = 6
  private val keys           = List.tabulate(8)(i => Store.Key(s"eth_chainId_$i", None))
  private[remotes] val modes = List(
    Mode("whole", Int.MaxValue, 99),
    Mode("256KiB", 262144, 99),
    Mode("1MiB", 1048576, 99)
  )
  private val noFallback = new Remote:
    override val healthCheck: Check            = Check.always
    def apply(req: RPCRequest): ResponseStream = throw new IllegalStateException("benchmark cache miss")

  private def entry(bytes: Int): Store.Entry =
    val start  = "{\"jsonrpc\":\"2.0\",\"result\":\""
    val end    = "\"}"
    val random = new Random(42)
    val data   = new Array[Byte](bytes)
    random.nextBytes(data)
    // Use a JSON-safe ASCII alphabet. Sizes refer to the stored object without the caller ID.
    data.indices.foreach(i => data(i) = ('0' + (data(i) & 31)).toByte)
    start.getBytes(UTF_8).copyToArray(data)
    end.getBytes(UTF_8).copyToArray(data, bytes - end.length)
    Store.Entry(ResponseStream.Materialized(Chunk.array(data)))

  private[remotes] def client(port: Int, mode: Mode, seed: Option[Store.Entry]): Resource[IO, Cached] =
    val uri  = PostgresUri.parse(s"postgresql://postgres@localhost:$port/postgres").fold(sys.error, identity)
    val desc = StoreStrategyDesc.Postgresql(uri, "evm:1", "bench", 4, 10.seconds, 10.seconds)
    for
      store <- Postgresql.withPageSize(mode.name, desc, mode.pageBytes)
      _     <- Resource.eval((IO.sleep(5.millis) *> store.healthCheck.get).iterateUntil(identity).timeout(10.seconds))
      _     <- Resource.eval(seed.traverse_ { value =>
        keys.traverse_ { key =>
          store.put(key, StoredResponse(value, 10.minutes.fromNow)) *>
            (IO.sleep(5.millis) *> store.getAll(List(key)))
              .iterateUntil(_.get(key).exists(_.bodySize == value.bodySize))
              .timeout(15.seconds)
              .void
        }
      })
      cache <- Cached.resource(noFallback, store, 10.minutes, mode.name)
    yield cache

  private[remotes] final case class Sample(first: Long, total: Long, largest: Int)

  // Count allocations across all worker threads. This includes unrelated runtime activity and garbage.
  private[remotes] val allocated: IO[Long] = IO.delay {
    val bean = ManagementFactory.getThreadMXBean.asInstanceOf[com.sun.management.ThreadMXBean]
    require(bean.isThreadAllocatedMemoryEnabled, "Thread allocation counters must be enabled")
    bean.getTotalThreadAllocatedBytes
  }

  private[remotes] def measure(cache: Cached, mode: Mode, bytes: Int, request: RPCRequest): IO[Sample] =
    for
      start             <- IO.monotonic
      first             <- IO.ref(Option.empty[Long])
      (length, largest) <- cache(request)
        .encode(Shape.Single)
        .zipWithIndex
        .evalTap {
          case (_, 0L) => IO.monotonic.flatMap(now => first.set(Some((now - start).toNanos)))
          case _       => IO.unit
        }
        .compile
        .fold((0L, 0)) { case ((n, max), (part, _)) => (n + part.size, max.max(part.size)) }
      stop    <- IO.monotonic
      latency <- first.get
      _       <- IO.raiseWhen(length != mode.expected(bytes))(new IllegalStateException(s"unexpected size $length"))
      _       <- IO.raiseWhen(mode.pageBytes >= bytes && largest != bytes - 1)(
        new IllegalStateException("whole replay was split")
      )
    yield Sample(latency.getOrElse(sys.error("empty response")), (stop - start).toNanos, largest)

  private[remotes] def report(label: String, size: Int, mode: Mode, data: List[Sample], kib: Double): IO[Unit] =
    def ms(metric: Sample => Long, p: Double): Double =
      data.map(metric).sorted.apply(math.ceil(p * data.size).toInt - 1) / 1e6
    IO.println(
      f"BENCH $label $size%9d ${mode.name}%7s ${ms(_.first, .5)}%8.3f ${ms(_.first, .95)}%8.3f ${ms(_.total, .5)}%8.3f ${ms(_.total, .95)}%8.3f ${data.map(_.largest).max}%9d $kib%10.1f n=${data.size}"
    )

  private def compare(pg: EmbeddedPostgres, size: Int): IO[Unit] =
    val value = entry(size)
    modes.traverse(mode => client(pg.getPort, mode, Some(value)).map(mode -> _)).use { clients =>
      // Rotate order so one mode does not systematically pay warmup or GC costs.
      (0 until (warmups + samples)).toList
        .traverse { round =>
          val offset = round % clients.size
          (clients.drop(offset) ++ clients.take(offset)).traverse { (mode, cache) =>
            for
              before <- allocated
              sample <- measure(cache, mode, size, mode.requests.head)
              after  <- allocated
            yield (mode, sample, after - before)
          }
        }
        .flatMap { runs =>
          modes.traverse_ { mode =>
            val data = runs.drop(warmups).flatten.collect { case (`mode`, sample, count) => sample -> count }
            report("single", size, mode, data.map(_._1), data.map(_._2).sum.toDouble / samples / 1024)
          }
        }
    } *> modes.traverse_(mode => PostgresqlReadLoad.fork(pg.getPort, mode, size))

  def run: IO[Unit] =
    Resource.make(IO.blocking(EmbeddedPostgres.builder().setPort(0).start()))(pg => IO.blocking(pg.close())).use { pg =>
      IO.blocking {
        Using.resource(pg.getPostgresDatabase.getConnection) { c =>
          Using.resource(c.createStatement())(
            _.execute(
              "CREATE UNLOGGED TABLE bench (key TEXT PRIMARY KEY, value BYTEA NOT NULL, expires_at TIMESTAMPTZ NOT NULL); CREATE INDEX ON bench (expires_at)"
            )
          )
        }
      } *> IO.println(
        "BENCH load bytes mode first_p50_ms first_p95_ms total_p50_ms total_p95_ms largest_bytes allocated_mean_KiB"
      ) *>
        List(4096, 1024 * 1024, 16 * 1024 * 1024).traverse_(size => IO.defer(compare(pg, size)))
    }
