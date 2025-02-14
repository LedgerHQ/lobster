//> using jar "../target/lobster-uber.jar"
import concurrent.duration.*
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

val fullNode = endpoint(fullNodeUri)
  .circuit(maxFailures = 3, resetTimeout = 1.minute, maxResetTimeout = 5.minutes, openWhen = isInternalServerError)
val archiveNode = endpoint(archiveNodeUri).trace
  .circuit(maxFailures = 3, resetTimeout = 1.minute, maxResetTimeout = 5.minutes, openWhen = isInternalServerError)
val fullNodeWithFallback = fullNode.fallback(archiveNode)
val fullNodeWithFailover = fullNodeWithFallback.jrpcFailover(archiveNode)
val proxy = switch(archiveNode)(
  "getAccountInfo" -> fullNodeWithFallback,
  "getMultipleAccounts" -> fullNodeWithFallback,
  "getBlock" -> fullNodeWithFailover,
  "getTransaction" -> fullNodeWithFallback.jrpcFailover(archiveNode, _.result.isEmpty),
  "getBlockHeight" -> fullNodeWithFallback,
  "getSlot" -> fullNodeWithFallback,
)
// getTransaction by signature sends null on full node, so let it on default archive node
// getSignatureForAddress sends empty array on full node, so let it on default archive node
// getTokenAccountsByOwner send time out, so let it on default archive node

quickPillarsApp(proxy)
