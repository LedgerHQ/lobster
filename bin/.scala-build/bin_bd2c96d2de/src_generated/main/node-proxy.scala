final class node$minusproxy$_ {
  def args       = node$minusproxy_sc.args$
  def scriptPath = """node-proxy.sc"""
  /*<script>*/
//> using jar "../target/lobster-uber.jar"
  import concurrent.duration.*
  import lobster.RequestID
  import lobster.WireRequest
  import lobster.scripting.dsl.*

  val expectedEnv       = Set("NODES_LIST", "REGULAR_NODE_PORT", "NODE_AUTH")
  lazy val envMissing   = expectedEnv.diff(sys.env.keySet)
  lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
  if envMissing.nonEmpty then throw new Exception(errorMessage)

  val nodesName = sys.env("NODES_LIST").split(",")

  if nodesName.isEmpty then throw new Exception("Nodes list is empty, please set NODES_LIST env variable")

  val nodes = nodesName.map { nodeName =>
    endpoint(
      nodeName,
      s"http://$nodeName:${sys.env("REGULAR_NODE_PORT")}",
      authToken = sys.env("NODE_AUTH"),
      healthCheck =
        Checks.jrpc(WireRequest(RequestID.Txt("healthCheck"), "getnetworkinfo", params = None)).every(500.millis)
    )
  }.toList

  val proxy = balance(nodes.map(node => (node, 1))*)

  startProxy(proxy)

  /*</script>*/ /*<generated>*/
  /*</generated>*/
}

object node$minusproxy_sc {
  private var args$opt0                   = Option.empty[Array[String]]
  def args$set(args: Array[String]): Unit = {
    args$opt0 = Some(args)
  }
  def args$opt: Option[Array[String]] = args$opt0
  def args$ : Array[String]           = args$opt.getOrElse {
    sys.error("No arguments passed to this script")
  }

  lazy val script = new node$minusproxy$_

  def main(args: Array[String]): Unit = {
    args$set(args)
    val _ = script.hashCode() // hashCode to clear scalac warning about pure expression in statement position
  }
}

export node$minusproxy_sc.script as node$minusproxy
