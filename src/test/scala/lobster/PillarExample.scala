package lobster

import cats.syntax.all.*
import lobster.scripting.*

val topology: Topology = http("http://localhost:8080").trace.pure

@main
def main() = lobster.pillars.quickRun(topology)
