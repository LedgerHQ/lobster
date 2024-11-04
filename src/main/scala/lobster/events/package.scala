package lobster.events

import lobster.*
import cats.data.EitherT
import cats.effect.IO
import cats.effect.Resource
import fs2.Stream
import fs2.concurrent.Topic

def create: Resource[IO, (Event => IO[Unit], Stream[IO, Event])] = {
  for {
    topic      <- Topic[IO, Event].toResource
    subscriber <- topic.subscribeAwaitUnbounded
    publisher = (event: Event) =>
      EitherT(topic.publish1(event)).leftMap(_ => new Exception("Failed to publish event, channel closed")).rethrowT
  } yield (publisher, subscriber)
}

class EventBus(topic: Topic[IO, Event]) {
  def publish(event: Event): IO[Unit] =
    EitherT(topic.publish1(event)).leftMap(_ => new Exception("Failed to publish event, channel closed")).rethrowT
  def subscribe: Resource[IO, Stream[IO, Event]] = topic.subscribeAwaitUnbounded
}
object EventBus:
  def apply: IO[EventBus]                 = Topic[IO, Event].map(new EventBus(_))
  def noopPublish(event: Event): IO[Unit] = IO.unit
