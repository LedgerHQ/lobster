package lobster

import cats.data.OptionT
import cats.effect.IO

case class RemoteClient(remote: Remote):

  // Normalize the response accordingly, reproducing the behavior of the
  // LobsterServer
  val normalized = new Remote {
    override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
      remote(req).map { res =>
        req.body.shape match
          case Shape.Single      => res.copy(body = res.body.head)
          case Shape.Multiple(n) => res.copy(body = res.body)
      }
    override def healthCheck: IO[Boolean] = IO.pure(true)
  }

  def process(req: HttpRequest): IO[Option[CompletedResponse]] =
    normalized(req).semiflatMap(CompletedResponse.fromHttpResponse).value
