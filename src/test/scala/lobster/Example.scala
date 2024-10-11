package lobster
import lobster.RemoteDesc
import lobster.circuitbreaker.CircuitBreakerRemote
import lobster.http4s.runProxy
import scala.concurrent.duration.*

@main 
def runExample: Unit =
  val token =  Some("ekxBLWNOTkNQdnhRR3p5eTJEQmo6eDMuQVlzb0pVLk4hd2FMTkpqcmY=")
  val desc =
    RemoteDesc.Switch(
      remotes = List(
        "eth_sendRawTransaction" ->
          RemoteDesc.FallBack(
            primary = RemoteDesc.CircuitBreaker(
              guarded = RemoteDesc.Endpoint("https://bitcoin-rpc.publicnode.com", None),
              config = CircuitBreakerRemote.Config.default.copy(
                maxFailures = 5,
                resetTimeout = 10.seconds
              )
            ),
            fallback = RemoteDesc.Endpoint("https://atlas.ovh.stg.ldg-tech.com/nodes/eth/erigon", token)
          )
      ),
      default = RemoteDesc.Endpoint("https://atlas.ovh.stg.ldg-tech.com/nodes/eth/erigon", token)
    )

  runProxy(desc)

