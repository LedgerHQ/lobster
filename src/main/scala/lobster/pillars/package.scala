package lobster.pillars
import cats.effect.*
import fs2.io.file.Path
import lobster.Lobster
import lobster.RemoteDesc
import pillars.*

def infos: AppInfo = lobster.pillars.BuildInfo.toAppInfo

def runPillars(proxy: RemoteDesc, path: Path) = {

  def run: Run[IO, IO[Unit]] = Lobster.of(proxy, config.api.http.host, config.api.http.port)

  Pillars.apply(infos, Seq.empty, path).use(run(using _))
}
