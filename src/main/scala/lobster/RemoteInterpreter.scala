package lobster

import cats.data.StateT
import cats.effect.IO
import cats.effect.Resource
import cats.effect.ResourceIO
import lobster.desc.RemoteDesc
import lobster.desc.TopologyDesc

type Env    = Map[RemoteDesc.Ref, Remote]
type Eff[A] = StateT[ResourceIO, Env, A]

object Eff {
  def fromIO[A](a: IO[A]): Eff[A]                 = StateT.liftF[ResourceIO, Env, A](a.toResource)
  def fromResourceIO[A](a: ResourceIO[A]): Eff[A] = StateT.liftF[ResourceIO, Env, A](a)
}

trait FlatRemoteInterpreter:

  def run(desc: RemoteDesc, context: Map[String, RemoteDesc]): Eff[Remote]
  def runA(desc: TopologyDesc): Resource[IO, Remote] =
    run(desc.root, desc.refs).runA(Map.empty)
