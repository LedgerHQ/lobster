final class mev$minusproxy$_ {
  def args       = mev$minusproxy_sc.args$
  def scriptPath = """mev-proxy.sc"""
  /*<script>*/
//> using jar "../target/lobster-uber.jar"
  import concurrent.duration.*
  import lobster.RequestID
  import lobster.WireRequest
  import lobster.scripting.dsl.*

  val expectedEnv =
    Set("REGULAR_NODE_HOST", "REGULAR_NODE_PORT", "MEV_BLINK_NODE_URI", "MEV_MERKLE_NODE_URI", "MEV_MERKLE_NODE_PATH")
  lazy val envMissing   = expectedEnv.diff(sys.env.keySet)
  lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
  if envMissing.nonEmpty then throw new Exception(errorMessage)

  val regularNodeUri    = s"http://${sys.env("REGULAR_NODE_HOST")}:${sys.env("REGULAR_NODE_PORT")}"
  val mevBlinkNodeUri   = sys.env("MEV_BLINK_NODE_URI")
  val mevMerkleNodeUri  = sys.env("MEV_MERKLE_NODE_URI")
  val mevMerkleNodePath = sys.env("MEV_MERKLE_NODE_PATH")

  val regularNode                        = endpoint("internalNode", regularNodeUri)
  val ledger_sendMevProtectedTransaction = "ledger_sendMevProtectedTransaction"

  val mevBlinkNode = endpoint(
    "blink",
    mevBlinkNodeUri,
    healthCheck = Checks
      .jrpc(WireRequest(id = RequestID.Txt("healthCheck"), method = "eth_chainId", params = None))
      .every(1.seconds)
  )
    .fallback(regularNode)

  val mevMerkleNode = endpoint(
    "merkle",
    mevMerkleNodeUri,
    mevMerkleNodePath,
    healthCheck = Checks.http("health").every(1.seconds)
  )
    .fallback(regularNode)

  val mevPool = balance((mevBlinkNode, 99), (mevMerkleNode, 1))
    .rewrite(ledger_sendMevProtectedTransaction -> "eth_sendRawTransaction")

  val mevProxy = switch(default = regularNode)(
    ledger_sendMevProtectedTransaction -> mevPool
  )

  startProxy(mevProxy)

  /*</script>*/ /*<generated>*/
  /*</generated>*/
}

object mev$minusproxy_sc {
  private var args$opt0                   = Option.empty[Array[String]]
  def args$set(args: Array[String]): Unit = {
    args$opt0 = Some(args)
  }
  def args$opt: Option[Array[String]] = args$opt0
  def args$ : Array[String]           = args$opt.getOrElse {
    sys.error("No arguments passed to this script")
  }

  lazy val script = new mev$minusproxy$_

  def main(args: Array[String]): Unit = {
    args$set(args)
    val _ = script.hashCode() // hashCode to clear scalac warning about pure expression in statement position
  }
}

export mev$minusproxy_sc.script as mev$minusproxy
