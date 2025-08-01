package lobster

import cats.data.StateT
import cats.effect.IO
import cats.effect.Resource
import cats.effect.ResourceIO
import lobster.desc.RemoteDesc

type Env    = Map[RemoteDesc, Remote]
type Eff[A] = StateT[ResourceIO, Env, A]

object Eff {
  def fromIO[A](a: IO[A]): Eff[A]                 = StateT.liftF[ResourceIO, Env, A](a.toResource)
  def fromResourceIO[A](a: ResourceIO[A]): Eff[A] = StateT.liftF[ResourceIO, Env, A](a)
}

trait RemoteInterpreter:

  def run(desc: RemoteDesc): Eff[Remote]
  def runA(desc: RemoteDesc): Resource[IO, Remote] = run(desc).runA(Map.empty)
