//> using jar "../target/lobster-uber.jar"
import concurrent.duration.*
import lobster.HealthCheckDesc.CheckJrpc
import lobster.RequestID
import lobster.WireRequest
import lobster.pillars.dsl.*
import lobster.scripting.dsl.*

val expectedEnv     = Set("REGULAR_NODE_HOST", "REGULAR_NODE_PORT", "MEV_NODE_URI")
lazy val envMissing = expectedEnv.diff(sys.env.keySet)
lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
if envMissing.nonEmpty then throw new Exception(errorMessage)

val regularNodeUri = s"http://${sys.env("REGULAR_NODE_HOST")}:${sys.env("REGULAR_NODE_PORT")}"
val mevNodeUri     = sys.env("MEV_NODE_URI")

val regularNode                        = endpoint("internalNode", regularNodeUri)
val ledger_sendMevProtectedTransaction = "ledger_sendMevProtectedTransaction"
val mevNode = endpoint(
  "blink",
  mevNodeUri,
  healthCheck =
    CheckJrpc(WireRequest(id = RequestID.Txt("healthCheck"), method = "eth_chainId", params = None)).every(1.seconds)
)
  .fallback(regularNode)
  .rewrite(ledger_sendMevProtectedTransaction -> "eth_sendRawTransaction")

val mevProxy = switch(default = regularNode)(
  ledger_sendMevProtectedTransaction -> mevNode
)

quickPillarsApp(mevProxy)
