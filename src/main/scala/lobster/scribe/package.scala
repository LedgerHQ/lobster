package lobster.scribe
import _root_.cats.effect.IO
import _root_.cats.syntax.all.*
import fs2.Stream
import lobster.events.*
import scribe.*
import scribe.mdc.MDC
import scribe.message.LoggableMessage

given Conversion[Event, LoggableMessage] with
  override def apply(e: Event): LoggableMessage = LoggableMessage.string2LoggableMessage(e.toString)

//      implicit def event2LoggableMessage(e: => Event): LogFeature                          = LoggableMessage.string2LoggableMessage(e.toString)
def eventLogger(events: Stream[IO, Event], level: Event => Level)(using logger: Scribe[IO], mdc: MDC): Stream[IO, Event] =
  events.evalTap: e =>
    logger.log(level(e), mdc, e)
  