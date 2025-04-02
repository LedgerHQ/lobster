package lobster.examples

import concurrent.duration.*
import lobster.pillars.dsl.*
import lobster.scripting.dsl.*

@main def main(): Unit =
  val regularNodeUri = "http://localhost:18545"
  val mevNodeUri     = "http://localhost:28545"

  val regularNode = endpoint(regularNodeUri)
  val mevNode = endpoint(mevNodeUri).trace
    .circuit(maxFailures = 3, resetTimeout = 1.minute, maxResetTimeout = 5.minutes, openWhen = isInternalServerError)
    .fallback(regularNode)
    .rewrite("ledger_sendMevProtectedTransaction" -> "eth_sendRawTransaction")

  val mevProxy = switch(default = regularNode)(
    "ledger_sendMevProtectedTransaction" -> mevNode
  )
  quickPillarsApp(mevProxy)
