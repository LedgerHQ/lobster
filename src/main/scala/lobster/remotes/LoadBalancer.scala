package lobster
package remotes

import cats.effect.IO
import cats.effect.Ref
import cats.effect.kernel.Resource
import cats.syntax.all.*
import lobster.*
import scala.annotation.tailrec

class LoadBalancer private (remotes: List[Remote], index: Ref[IO, Int]) extends Remote:
  override def apply(req: HttpRequest): Resource[IO, RouteResult] =
    select.toResource.flatMap:
      case Some(remote) => remote(req)
      case None         => RouteResult.NotFound.pure

  override def healthCheck: IO[Boolean] = healthyRemotes.map(_.nonEmpty)

  private def select: IO[Option[Remote]] =
    healthyRemotes.flatMap:
      case Nil     => None.pure
      case remotes => index.updateAndGet(i => (i + 1) % remotes.size).map(remotes.get(_))

  private def healthyRemotes: IO[List[Remote]] =
    remotes.traverseFilter(remote => remote.healthCheck.map(b => Option.when(b)(remote)))

object LoadBalancer:

  def roundRobin(remotes: List[Remote]): IO[LoadBalancer] = apply(remotes.map(_ -> 1).toMap)
  def apply(remotes: Map[Remote, Int]): IO[LoadBalancer] =
    Ref.of[IO, Int](0).map(new LoadBalancer(makeList(remotes), _))

  private def makeList(remotes: Map[Remote, Int]): List[Remote] =
    normalizeWeights(remotes)
      .flatMap((remote, weight) => LazyList.fill(weight)(remote))
      .toList

  private def normalizeWeights(remotes: Map[Remote, Int]): Map[Remote, Int] =
    @tailrec
    def gcd(a: Int, b: Int): Int = if b == 0 then a else gcd(b, a % b)
    val theGcd                   = remotes.values.reduce(gcd)
    remotes.view.mapValues(_ / theGcd).toMap

end LoadBalancer
