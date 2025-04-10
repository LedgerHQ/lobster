//> using jar "../target/lobster-uber.jar"
import concurrent.duration.*
import lobster.JrpcRequest
import lobster.JrpcResponseFilter.*
import lobster.RequestID
import lobster.pillars.dsl.*
import lobster.scripting.dsl.*

val expectedEnv     = Set("REGULAR_NODE_HOST", "REGULAR_NODE_PORT", "ARCHIVE_NODE_URI")
lazy val envMissing = expectedEnv.diff(sys.env.keySet)
lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
if envMissing.nonEmpty then throw new Exception(errorMessage)

val fullNodeUri    = s"http://${sys.env("REGULAR_NODE_HOST")}:${sys.env("REGULAR_NODE_PORT")}"
val archiveNodeUri = sys.env("ARCHIVE_NODE_URI")
val fullNode = endpoint("Internal Solana Node",
  fullNodeUri,
  healthCheck = Checks.jrpc(JrpcRequest(RequestID.Txt("healthCheck"), "getHealth", params = None)).every(100.millis)
)
val archiveNode                     = endpoint("Helius backend", archiveNodeUri).trace
val fullNodeWithFallback            = fullNode.fallback(archiveNode)
val fullNodeWithErrorFailover       = fullNodeWithFallback.jrpcFailover(archiveNode)
val fullNodeWithEmptyResultFailover = fullNodeWithFallback.jrpcFailover(archiveNode, Not(IsSuccess))
val proxy = switch(archiveNode)(
  "getAccountInfo"                    -> fullNodeWithFallback,
  "getMultipleAccounts"               -> fullNodeWithFallback,
  "getBlock"                          -> fullNodeWithErrorFailover,
  "getTransaction"                    -> fullNodeWithEmptyResultFailover,
  "getBlockHeight"                    -> fullNodeWithFallback,
  "getSlot"                           -> fullNodeWithFallback,
  "getBalance"                        -> fullNodeWithFallback,
  "getMinimumBalanceForRentExemption" -> fullNodeWithFallback,
  "getLatestBlockhash"                -> fullNodeWithFallback,
  "getFeeForMessage"                  -> fullNodeWithFallback,
  "getRecentPrioritizationFees"       -> fullNodeWithFallback,
  "simulateTransaction"               -> fullNodeWithFallback,
  "getEpochInfo"                      -> fullNodeWithFallback,
  "getInflationReward"                -> fullNodeWithErrorFailover,
  "getBlockTime"                      -> fullNodeWithErrorFailover
)
// getSignatureForAddress sends empty array on full node, so let it on default archive node
// getTokenAccountsByOwner send time out, so let it on default archive node

quickPillarsApp(proxy)
