package lobster

import cats.effect.IO
import cats.syntax.all.*
import lobster.JrpcFailover.UsingJrpcFailover
import lobster.events.Event

class JrpcFailover(primary: Remote, secondary: Remote, publish: Event => IO[Unit]) extends Remote:
  override def apply(req: HttpRequest): IO[Response] =
    primary.apply(req).flatMap { response =>
      response match
        case HttpResponse(_, jrpcResponses) =>
          val idInError = jrpcResponses.collect { case JrpcResponse(id, _, Some(_), _) =>
            id
          }
          if idInError.isEmpty then response.pure[IO]
          else
            val failedRequests = req.copy(body = req.body.filter(rpc => idInError.contains(rpc.id)))
            publish(UsingJrpcFailover) *> secondary.apply(failedRequests).map {
              case HttpResponse(_, newBody) =>
                HttpResponse(200, (newBody ++ jrpcResponses.filterNot(_.error.isDefined)).sortBy(_.id))
              case _ => response
            }
        case _ => response.pure[IO]
    }

  override def healthCheck: IO[Boolean] =
    primary.healthCheck.flatMap:
      case true  => true.pure[IO]
      case false => secondary.healthCheck

object JrpcFailover:
  case object UsingJrpcFailover extends Event
  def apply(primary: Remote, secondary: Remote)(using publish: Event => IO[Unit]): Remote =
    new JrpcFailover(primary, secondary, publish)
