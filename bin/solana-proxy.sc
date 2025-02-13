//> using jar "../target/lobster-uber.jar"
import concurrent.duration.*
import lobster.pillars.dsl.*
import lobster.scripting.dsl.*

val expectedEnv       = Set("REGULAR_NODE_HOST", "REGULAR_NODE_PORT", "ARCHIVE_NODE_URI")
lazy val envMissing   = expectedEnv.diff(sys.env.keySet)
lazy val errorMessage = s"""Missing env vars:
                           | - expected: $expectedEnv
                           | - missing $envMissing""".stripMargin
if envMissing.nonEmpty then throw new Exception(errorMessage)

val fullNodeUri = s"http://${sys.env("REGULAR_NODE_HOST")}:${sys.env("REGULAR_NODE_PORT")}"
val archiveNodeUri     = sys.env("ARCHIVE_NODE_URI")

val fullNode = endpoint(fullNodeUri)
val archiveNode = endpoint(archiveNodeUri).trace
  .circuit(maxFailures = 3, resetTimeout = 1.minute, maxResetTimeout = 5.minutes, openWhen = isInternalServerError)
val fullNodeWithFailover = fullNode.fallback(archiveNode).jrpcFailover(archiveNode)

quickPillarsApp(fullNodeWithFailover)
