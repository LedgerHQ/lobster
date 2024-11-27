package lobster.log4cats

import cats.effect.IO
import fs2.Stream
import lobster.events.Event
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.extras.LogLevel
import org.typelevel.log4cats.extras.LogMessage
import org.typelevel.log4cats.slf4j.Slf4jFactory

given LoggerFactory[IO] = Slf4jFactory.create[IO]
val lobsterLogger       = LoggerFactory[IO].getLoggerFromName("lobster.logger")

def defaultLevel(e: Event): LogLevel = LogLevel.Info
def eventLogger(events: Stream[IO, Event], levels: Event => LogLevel): Stream[IO, Event] =
  events.evalTap: e =>
    LogMessage.log(LogMessage(levels(e), None, e.toString), lobsterLogger)
