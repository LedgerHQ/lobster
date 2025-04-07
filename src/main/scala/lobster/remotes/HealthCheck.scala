package lobster.remotes

import cats.data.OptionT
import cats.effect.IO
import cats.effect.kernel.Resource
import lobster.*
import scala.concurrent.duration.FiniteDuration

object HealthCheck {

  def create(parent: Remote, method: String, period: FiniteDuration): Resource[IO, Remote] =

    val checkRequest = HttpRequest("/", Bag.Single(JrpcRequest(0, method, None)), Map.empty)

    def check: IO[Boolean] =
      parent.healthCheck.flatMap {
        case true =>
          parent(checkRequest)
            .map { case HttpResponse(status, body) =>
              status == 200 && body.toList.forall(_.error.isEmpty)
            }
            .getOrElse(false)
        case false => IO.pure(false)
      }

    Resource.eval(IO.ref(true)).flatMap { ref =>
      val bg = check.attempt.flatMap {
        case Right(bool) => ref.set(bool)
        case Left(error) => ref.set(false)
      }
      (bg *> IO.sleep(period)).foreverM.background.map { _ =>
        new Remote {
          override def apply(req: HttpRequest): OptionT[IO, HttpResponse] = parent(req)

          override def healthCheck: IO[Boolean] = ref.get

        }

      }
    }

}
