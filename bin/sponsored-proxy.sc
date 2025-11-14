//> using jar "../target/lobster-uber.jar"
import concurrent.duration.*
import lobster.RequestID
import lobster.WireRequest
import lobster.scripting.dsl.*

val expectedEnv =
  Set("NODES_LIST", "REGULAR_NODE_PORT", "MEV_BLINK_API_KEY", "SPONSORED_BLINK_API_KEY", "MEV_MERKLE_API_KEY")
lazy val envMissing   = expectedEnv.diff(sys.env.keySet)
lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
if envMissing.nonEmpty then throw new Exception(errorMessage)

val merkleNodeUri     = "https://mempool.merkle.io"
val mevMerkleApiKey   = sys.env("MEV_MERKLE_API_KEY")
val mevMerkleNodePath = s"rpc/eth/$mevMerkleApiKey"

val blinkNodeUri          = "https://eth.blinklabs.xyz/v1"
val mevBlinkApiKey        = sys.env("MEV_BLINK_API_KEY")
val sponsoredBlinkApiKey  = sys.env("SPONSORED_BLINK_API_KEY")
val mevBlinkNodeUri       = s"$blinkNodeUri/$mevBlinkApiKey"
val sponsoredBlinkNodeUri = s"$blinkNodeUri/$sponsoredBlinkApiKey"

val nodesName = sys
  .env("NODES_LIST")
  .split(",")

if nodesName.isEmpty then throw new Exception("Nodes list is empty, please set NODES_LIST env variable")

val nodes = nodesName.map { nodeName =>
  endpoint(
    nodeName,
    s"http://$nodeName:${sys.env("REGULAR_NODE_PORT")}",
    healthCheck =
      Checks.enabled // jrpc(WireRequest(RequestID.Txt("healthCheck"), "getnetworkinfo", params = None)).every(500.millis)
  )
}.toList

val regularNode = balance(nodes.map(node => (node, 1))*)

val ledger_sendMevProtectedTransaction = "ledger_sendMevProtectedTransaction"
val ledger_sendSponsoredTransaction    = "ledger_sendSponsoredTransaction"

val mevBlinkNode = endpoint(
  "blink",
  mevBlinkNodeUri,
  healthCheck =
    Checks.jrpc(WireRequest(id = RequestID.Txt("healthCheck"), method = "eth_chainId", params = None)).every(1.seconds)
)
  .fallback(regularNode)

val mevMerkleNode = endpoint(
  "merkle",
  mevMerkleNodeUri,
  mevMerkleNodePath,
  healthCheck = Checks.http("health").every(1.seconds)
)
  .fallback(regularNode)

val mevPool = balance((mevBlinkNode, 50), (mevMerkleNode, 50))
  .rewrite(ledger_sendMevProtectedTransaction -> "eth_sendRawTransaction")

val blinkSponsoredNode = endpoint(
  "blink_sponsored",
  sponsoredBlinkNodeUri,
  healthCheck =
    Checks.jrpc(WireRequest(id = RequestID.Txt("healthCheck"), method = "eth_chainId", params = None)).every(1.seconds)
)
  .fallback(regularNode)
  .rewrite(ledger_sendSponsoredTransaction -> "eth_sendRawTransaction")

val proxy = switch(default = regularNode)(
  ledger_sendMevProtectedTransaction -> mevPool,
  ledger_sendSponsoredTransaction    -> blinkSponsoredNode
)

startProxy(proxy)
