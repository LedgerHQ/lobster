package lobster.ledger

import lobster.*

def rewriteMevProtectedSend(req: HttpRequest): HttpRequest =
  val ledgerSend = "ledger_sendMevProtectedTransaction"
  val vanillaSend = "eth_sendRawTransaction"
    val body = req.body.map: jrpcRequest =>
      if jrpcRequest.method == ledgerSend then jrpcRequest.copy(method = vanillaSend)
      else jrpcRequest
    req.copy(body = body)
