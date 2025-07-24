//> using jar "../target/lobster-uber.jar"
import concurrent.duration.*
import lobster.RequestID
import lobster.WireRequest
import lobster.scripting.dsl.*

val expectedEnv     = Set("NODES_LIST", "REGULAR_NODE_PORT", "NODE_AUTH")
lazy val envMissing = expectedEnv.diff(sys.env.keySet)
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
      healthCheck = Checks.jrpc(WireRequest(RequestID.Txt("healthCheck"), "getnetworkinfo", params = None)).every(500.millis)
    )
  }.toList

val proxy = balance(nodes.map(node => (node, 1))*)

startProxy(proxy)
