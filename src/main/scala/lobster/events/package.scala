package lobster.events

import cats.data.EitherT
import cats.effect.IO
import cats.effect.Resource
import fs2.Stream
import fs2.concurrent.Topic
trait Event

def create: Resource[IO, (Event => IO[Unit], Stream[IO, Event])] = {
  for {
    topic <- Topic[IO, Event].toResource
    subscriber <- topic.subscribeAwaitUnbounded
    publisher  = (event: Event) => EitherT(topic.publish1(event)).leftMap(_ => new Exception("Failed to publish event, channel closed")).rethrowT
  } yield (publisher, subscriber)
}

class Builder(topic: Topic[IO, Event]) {
   def publish(event: Event): IO[Unit] = EitherT(topic.publish1(event)).leftMap(_ => new Exception("Failed to publish event, channel closed")).rethrowT  
   def subscribe: Resource[IO, Stream[IO, Event]] = topic.subscribeAwaitUnbounded
}
object Builder:
  def apply: IO[Builder] = Topic[IO, Event].map(new Builder(_))