package lobster.pillars
import cats.effect.*
import fs2.io.file.Path
import lobster.Http4sInterpreter
import lobster.LobsterClient
import lobster.LobsterServer
import lobster.RemoteDesc
import pillars.*

def infos: AppInfo = BuildInfo.toAppInfo

def runPillars(proxy: RemoteDesc, path: Path) = {

  def run: Run[IO, IO[Unit]] =
    (for
      client <- LobsterClient.of
      remote <- Http4sInterpreter(Observability[IO].metrics, client).runA(proxy)
      _      <- LobsterServer.of(config.api.http.host, config.api.http.port, remote)
    yield ()).useForever

  Pillars.apply(infos, Seq.empty, path).use(run(using _))
}
