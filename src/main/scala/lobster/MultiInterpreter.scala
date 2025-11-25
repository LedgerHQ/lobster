package lobster

import cats.effect.IO
import cats.syntax.all.*
import lobster.desc.TopologyDesc
import org.http4s.Uri
import org.typelevel.otel4s.metrics.Meter

class MultiInterpreter(meter: Meter[IO]) {

  def run(desc: TopologyDesc.Multi): Eff[Map[Uri.Path, Remote]] =
    desc.frontends.toList
      .traverse: (name, frontend) =>
        SimpleInterpreter(meter).runAndInstrument(name, frontend.remote, desc.backends).tupleLeft(frontend.path)
      .map: frontends =>
        frontends.toMap

}
