// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.effect.ExitCode
import cats.effect.IO
import cats.effect.IOApp
import fs2.io.file.Files
import fs2.io.file.Path
import lobster.cache.ResponseCache
import lobster.desc.*
import scribe.cats.io.*
import scribe.writer.ConsoleWriter

object Lobster extends IOApp:

  def initializeLogging(minimumLogLevel: scribe.Level): IO[Unit] =
    IO.delay {
      scribe.Logger.root
        .clearHandlers()
        .clearModifiers()
        .withHandler(
          formatter = scribe.format.Formatter.compact,
          writer = JsonLogTransformer.writer(ConsoleWriter),
          minimumLevel = Some(minimumLogLevel)
        )
        .replace()
    }

  def of(desc: LobsterDesc): IO[Unit] =
    (for {
      _     <- initializeLogging(desc.log).toResource
      meter <- Telemetry.initialize(desc.telemetry, desc.telemetryServiceName)
      cache <- ResponseCache.of(desc.cache, meter)
      _     <- desc.remote match
        case t: TopologyDesc.Simple =>
          for
            remote <- SimpleInterpreter(meter, cache).runA("entrypoint", t)
            _      <- (
              LobsterServer
                .singleEntrypoint(desc.host, desc.port, remote, desc.parsing)
                .onFinalize(info("Lobster server stopped")),
              LobsterServer
                .singleAdmin(desc.adminHost, desc.adminPort, remote)
                .onFinalize(info("Admin server stopped"))
            ).parTupled
          yield ()
        case t: TopologyDesc.Multi =>
          for
            remotes <- MultiInterpreter(meter, cache).runA(t)
            _       <- (
              LobsterServer
                .multiEntrypoint(desc.host, desc.port, remotes, desc.parsing)
                .onFinalize(info("Lobster server stopped")),
              LobsterServer
                .multiAdmin(desc.adminHost, desc.adminPort, remotes)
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
              case Right(value) => Lobster.of(value).as(ExitCode.Error)
          }
        }

      case None =>
        IO.println("Please provide a path to a configuration file.").as(ExitCode.Error)
