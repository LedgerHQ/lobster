package lobster

import lobster.scripting.*
import cats.syntax.all.*

val topology: Topology = http("http://localhost:8080").trace.pure

@main
def main() = lobster.pillars.quickRun(topology)
