package lobster
import cats.effect.IO
import cats.syntax.all.*
import lobster.scripting.*
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request as Http4sRequest
import org.http4s.Response as Http4sResponse
import org.http4s.Status
import org.http4s.Uri
import scala.concurrent.duration.*

class IntegrationTest extends munit.CatsEffectSuite {

  test("run a local node and try the proxy end to end") {
    val remotePort         = 8888
    val topology: Topology = http(s"http://localhost:$remotePort").trace.pure

    val remoteResponse = """[{"jsonrpc":"2.0","id":1,"result":42}]"""
    val remoteRoutes = HttpRoutes.of[IO] { case _ =>
      IO.pure(Http4sResponse[IO](status = Status.Ok).withEntity(remoteResponse))
    }

    (for {

      // start the fake node
      _ <- Fixtures.serve(remoteRoutes, remotePort)

      // start the proxy
      proxyPort = 8082
      proxyOutcome <- defaultEnv(topology, proxyPort).useForever.background
      // .useForever.background may not be ready yet, so we wait a bit
      _      <- IO.sleep(1.second).toResource

      // call the proxy
      client <- createEmberClient
      response <- client.run(
        Http4sRequest[IO](uri = Uri.unsafeFromString(s"http://localhost:$proxyPort"), method = Method.POST)
          .withEntity("""[{"id":1,"jsonrpc":"2.0","method":"method","params":null}]""")
      )
      body <- body(response).toResource
    } yield {
      assertEquals(body, """[{"id":1,"result":42,"error":null,"jsonrpc":"2.0"}]""")
      assertEquals(response.status, Status.Ok)
    }).use_

  }

  def body(response: Http4sResponse[IO]): IO[String] = response.bodyText.compile.string
}
