package lobster.remotes
import cats.effect.IO
import cats.effect.Ref
import cats.effect.Resource
import lobster.*
import scala.concurrent.duration.FiniteDuration

class RefChecker(remote: Remote, healthCheckCache: Ref[IO, Boolean]) extends Remote:
  override def apply(req: HttpRequest): IO[Response] = remote(req)
  override def healthCheck: IO[Boolean]              = healthCheckCache.get

object RefChecker:
  /**
   * Use this builder if remote has an expensive `healthCheck` operation (like an HTTP call).
   * A ref is used to cache the result of the health check. The health check is performed periodically in the background
   * updating the ref.
   *
   * @param remote the remote to check
   * @param period the period before updating the status
   * @return
   */
  def periodicHealthCheck(remote: Remote, period: FiniteDuration): Resource[IO, Remote] =
    for
      initStatus       <- remote.healthCheck.toResource
      healthCheckCache <- IO.ref(initStatus).toResource
      handle           <- remote.healthCheck.delayBy(period).flatMap(healthCheckCache.set).foreverM.background
    yield new RefChecker(remote, healthCheckCache)
