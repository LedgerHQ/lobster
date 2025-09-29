package lobster.remotes

import cats.effect.IO
import cats.effect.kernel.Resource
import lobster.*

object Rewrite {
  def create(parent: Remote, mapping: Map[String, String]): Remote =

    def rewriteOrKeep(input: String): String =
      mapping.getOrElse(input, input)

    new Remote {
      override def apply(req: HttpRequest): Resource[IO, RouteResult] =
        val rewritten = req.body.copy(values = req.body.values.map(req => req.copy(method = rewriteOrKeep(req.method))))
        parent(req.copy(body = rewritten))

      override def healthCheck: IO[Boolean] = parent.healthCheck

    }
}
