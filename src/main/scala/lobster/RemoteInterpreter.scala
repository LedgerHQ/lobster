package lobster

import cats.data.StateT
import cats.effect.IO
import cats.effect.Resource
import cats.effect.ResourceIO
import lobster.desc.FlatRemoteDesc
import lobster.desc.RemoteDesc
import lobster.desc.TopologyDesc

type Env    = Map[RemoteDesc, Remote]
type Eff[A] = StateT[ResourceIO, Env, A]

object Eff {
  def fromIO[A](a: IO[A]): Eff[A]                 = StateT.liftF[ResourceIO, Env, A](a.toResource)
  def fromResourceIO[A](a: ResourceIO[A]): Eff[A] = StateT.liftF[ResourceIO, Env, A](a)
}

trait RemoteInterpreter:

  def run(desc: RemoteDesc): Eff[Remote]
  def runA(desc: RemoteDesc): Resource[IO, Remote] = run(desc).runA(Map.empty)

type FlatEnv    = Map[FlatRemoteDesc.Ref, Remote]
type FlatEff[A] = StateT[ResourceIO, FlatEnv, A]

object FlatEff {
  def fromIO[A](a: IO[A]): FlatEff[A]                 = StateT.liftF[ResourceIO, FlatEnv, A](a.toResource)
  def fromResourceIO[A](a: ResourceIO[A]): FlatEff[A] = StateT.liftF[ResourceIO, FlatEnv, A](a)
}

trait FlatRemoteInterpreter:

  def run(desc: FlatRemoteDesc, context: Map[String, FlatRemoteDesc]): FlatEff[Remote]
  def runA(desc: TopologyDesc): Resource[IO, Remote] =
    run(desc.root, desc.refs).runA(Map.empty)
