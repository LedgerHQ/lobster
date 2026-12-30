// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.ExitCode
import cats.effect.IO
import cats.effect.IOApp
import fs2.io.file.Files
import fs2.io.file.Path
import lobster.desc.*
import scribe.cats.io.*
import scribe.writer.ConsoleWriter

object Lobster extends IOApp:

  def initializeLogging(minimumLogLevel: scribe.Level): IO[Unit] =
    IO.delay {
      scribe.Logger.root
        .clearHandlers()
        .clearModifiers()
        .withMinimumLevel(minimumLogLevel)
        .withHandler(
          formatter = scribe.format.Formatter.compact,
          writer = JsonLogTransformer.writer(ConsoleWriter),
          minimumLevel = Some(minimumLogLevel)
        )
        .replace()
    }

  /**
   * Wires the application. Process-global concerns such as logging are the
   * caller's job: `of` is also used from tests, which share one JVM.
   */
  def of(desc: LobsterDesc): IO[Unit] =
    (for {
      meter <- Telemetry.initialize(desc.telemetry, desc.telemetryServiceName)
      _     <-
        for
          remotes <- MultiInterpreter(meter, desc.cache, desc.maxResponseBufferBytes).runA(desc.remote)
          sampler = desc.sampler.fold(RequestSampler.noop)(RequestSampler.of)
          _ <- (
            LobsterServer
              .multiEntrypoint(
                desc.host,
                desc.port,
                remotes,
                desc.parsing,
                meter,
                desc.maxIncomingBatchSize,
                userAgents = UserAgent.Matcher(desc.userAgents),
                requestIdMode = RequestIdMode.fromPreserveFlag(desc.tempFfPreserveRequestIdType),
                sampler = sampler
              )
              .onFinalize(info("Lobster server stopped")),
            LobsterServer
              .multiAdmin(desc.adminHost, desc.adminPort, remotes, sampler)
              .onFinalize(info("Admin server stopped"))
          ).parTupled
        yield ()
    } yield ()).useForever

  override def run(args: List[String]): IO[ExitCode] =
    args.headOption match
      case Some(path) =>
        Files[IO].readUtf8(Path(path)).compile.string.flatMap { data =>
          IO.delay(sys.env).flatMap { env =>
            config.parse(data, env) match
              case Left(error) =>
                IO.println(s"Failed to parse configuration file : $error").as(ExitCode.Error)
              case Right(value) =>
                initializeLogging(value.log) *> Lobster.of(value).as(ExitCode.Error)
          }
        }

      case None =>
        IO.println("Please provide a path to a configuration file.").as(ExitCode.Error)
