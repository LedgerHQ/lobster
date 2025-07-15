package lobster.remotes

import cats.data.OptionT
import cats.effect.IO
import lobster.*

object Rewrite {
  def create(parent: Remote, mapping: Map[String, String]): Remote =

    def rewriteOrKeep(input: String): String =
      mapping.getOrElse(input, input)

    new Remote {
      override def apply(req: HttpRequest): OptionT[IO, HttpResponse] =
        val rewritten = req.body.copy(values = req.body.values.map(req => req.copy(method = rewriteOrKeep(req.method))))
        parent(req.copy(body = rewritten))

      override def healthCheck: IO[Boolean] = parent.healthCheck

    }
}
