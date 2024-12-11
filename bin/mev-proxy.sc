//> using jar "../target/lobster-uber.jar"
import lobster.ledger.rewriteMevProtectedSend
import lobster.scripting.dsl.*
import lobster.pillars.dsl.*

import scala.concurrent.duration.*

val expectedEnv       = Set("REGULAR_NODE_HOST", "REGULAR_NODE_PORT", "MEV_NODE_URI")
lazy val envMissing   = expectedEnv.diff(sys.env.keySet)
lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
if envMissing.nonEmpty then throw new Exception(errorMessage)

val regularNodeUri = s"http://${sys.env("REGULAR_NODE_HOST")}:${sys.env("REGULAR_NODE_PORT")}"
val mevNodeUri     = sys.env("MEV_NODE_URI")

val regularNode = endpoint(regularNodeUri)
val mevNode     = endpoint(mevNodeUri)
  .circuit(maxFailures = 3, resetTimeout = 1.minute, maxResetTimeout = 5.minutes, openWhen = isInternalServerError)
  .fallback(regularNode)
  .mapRequest(rewriteMevProtectedSend)
val mevProxy = switch(default = regularNode)(
  "ledger_sendMevProtectedTransaction" -> mevNode,
)

quickPillarsApp(mevProxy)
