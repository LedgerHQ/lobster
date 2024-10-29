package lobster.logger

import cats.effect.IO
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.extras.LogLevel
import org.typelevel.log4cats.slf4j.Slf4jFactory
import fs2.Stream
import org.typelevel.log4cats.extras.LogMessage
import lobster.events.Event

given LoggerFactory[IO] = Slf4jFactory.create[IO]

/** This is a dedicated event meant to be logged */
case class LogEvent(log: LogMessage) extends Event

/**
 * Log all LogEvent events
 */
def processLogEvent(events: Stream[IO, Event]): Stream[IO, Event] =
  val logger = LoggerFactory[IO].getLoggerFromName("lobster.logger")
  events.evalTap:
    case LogEvent(log) => LogMessage.log(log, logger)
    case _ => IO.unit
  

def logAllOtherEvents(events: Stream[IO, Event], level: LogLevel): Stream[IO, Event] =
    val logger = LoggerFactory[IO].getLoggerFromName("lobster.logger")
    events.evalTap:
      case e if !e.isInstanceOf[LogEvent] => LogMessage.log(LogMessage(level, None, e.toString), logger)
      case _ => IO.unit