package lobster.examples

import concurrent.duration.*
import lobster.ledger.rewriteMevProtectedSend
import lobster.pillars.dsl.*
import lobster.scripting.dsl.*

@main def main(): Unit =
  val regularNodeUri = "http://localhost:18545"
  val mevNodeUri     = "http://localhost:28545"

  val regularNode = endpoint(regularNodeUri)
  val mevNode = endpoint(mevNodeUri).trace
    .circuit(maxFailures = 3, resetTimeout = 1.minute, maxResetTimeout = 5.minutes, openWhen = isInternalServerError)
    .fallback(regularNode)
    .mapRequest(rewriteMevProtectedSend)

  val mevProxy = switch(default = regularNode)(
    "ledger_sendMevProtectedTransaction" -> mevNode
  )
  quickPillarsApp(mevProxy)
