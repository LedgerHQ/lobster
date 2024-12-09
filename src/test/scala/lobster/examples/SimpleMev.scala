package lobster.examples

import lobster.ledger.rewriteMevProtectedSend
import lobster.scripting.dsl.*

import scala.concurrent.duration.*

@main def main(): Unit =
  val regularNodeUri = "http://localhost:18545"
  val mevNodeUri     = "http://localhost:28545"

  val regularNode = endpoint(regularNodeUri).trace
  val mevNode     = endpoint(mevNodeUri).trace
    .mapRequest(rewriteMevProtectedSend)
    .trace

  val mevProxy = switch(default = regularNode)(
    "ledger_sendMevProtectedTransaction" -> mevNode,
  ).trace
  run(mevProxy, 8082)
