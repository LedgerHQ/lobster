package lobster

import cats.effect.IO
import cats.effect.kernel.Resource

case class RemoteClient(remote: Remote):

  // Normalize the response accordingly, reproducing the behavior of the
  // LobsterServer
  val normalized = new Remote {
    override def apply(req: HttpRequest): Resource[IO, RouteResult] =
      remote(req).map:
        case RouteResult.Found(res) =>
          val body = req.body.shape match
            case Shape.Single   => res.body.head
            case Shape.Multiple => res.body
          RouteResult.Found(res.copy(body = body))
        case RouteResult.NotFound => RouteResult.NotFound

    override def healthCheck: IO[Boolean] = IO.pure(true)
  }

  def process(req: HttpRequest): IO[Option[CompletedResponse]] =
    normalized(req).use:
      case RouteResult.NotFound   => IO.pure(None)
      case RouteResult.Found(res) => CompletedResponse.fromHttpResponse(res).map(Some(_))
