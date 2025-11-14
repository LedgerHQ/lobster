final class solana$minusproxy$_ {
  def args       = solana$minusproxy_sc.args$
  def scriptPath = """solana-proxy.sc"""
  /*<script>*/
//> using jar "../target/lobster-uber.jar"
  import concurrent.duration.*
  import lobster.JrpcResponseFilter.*
  import lobster.RequestID
  import lobster.WireRequest
  import lobster.scripting.dsl.*

  val expectedEnv       = Set("REGULAR_NODE_HOST", "REGULAR_NODE_PORT", "ARCHIVE_NODE_URI")
  lazy val envMissing   = expectedEnv.diff(sys.env.keySet)
  lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
  if envMissing.nonEmpty then throw new Exception(errorMessage)

  val fullNodeUri    = s"http://${sys.env("REGULAR_NODE_HOST")}:${sys.env("REGULAR_NODE_PORT")}"
  val archiveNodeUri = sys.env("ARCHIVE_NODE_URI")

  val fullNode = endpoint(
    "internalSolanaNode",
    fullNodeUri,
    healthCheck = Checks.jrpc(WireRequest(RequestID.Txt("healthCheck"), "getHealth", params = None)).every(100.millis)
  )

  val archiveNode                     = endpoint("heliusBackend", archiveNodeUri)
  val fullNodeWithFallback            = fullNode.fallback(archiveNode)
  val fullNodeWithErrorFailover       = fullNodeWithFallback.jrpcFailover(archiveNode)
  val fullNodeWithEmptyResultFailover = fullNodeWithFallback.jrpcFailover(archiveNode, Not(IsSuccess))
  val proxy                           = switch(archiveNode)(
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

  startProxy(proxy)

  /*</script>*/ /*<generated>*/
  /*</generated>*/
}

object solana$minusproxy_sc {
  private var args$opt0                   = Option.empty[Array[String]]
  def args$set(args: Array[String]): Unit = {
    args$opt0 = Some(args)
  }
  def args$opt: Option[Array[String]] = args$opt0
  def args$ : Array[String]           = args$opt.getOrElse {
    sys.error("No arguments passed to this script")
  }

  lazy val script = new solana$minusproxy$_

  def main(args: Array[String]): Unit = {
    args$set(args)
    val _ = script.hashCode() // hashCode to clear scalac warning about pure expression in statement position
  }
}

export solana$minusproxy_sc.script as solana$minusproxy
