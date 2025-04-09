package lobster.examples

import lobster.pillars.dsl.*
import lobster.scripting.dsl.*

@main def main(): Unit =
  val regularNodeUri = "http://localhost:18545"
  val mevNodeUri     = "http://localhost:28545"

  val regularNode = endpoint("regular", regularNodeUri)
  val mevNode = endpoint("MEV", mevNodeUri).trace
    .fallback(regularNode)
    .rewrite("ledger_sendMevProtectedTransaction" -> "eth_sendRawTransaction")

  val mevProxy = switch(default = regularNode)(
    "ledger_sendMevProtectedTransaction" -> mevNode
  )
  quickPillarsApp(mevProxy)
