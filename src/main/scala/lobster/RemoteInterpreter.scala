// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package lobster

import cats.data.StateT
import cats.effect.IO
import cats.effect.ResourceIO
import lobster.desc.RemoteDesc

type Env    = Map[RemoteDesc.Ref, Remote]
type Eff[A] = StateT[ResourceIO, Env, A]

object Eff {
  def fromIO[A](a: IO[A]): Eff[A]                 = StateT.liftF[ResourceIO, Env, A](a.toResource)
  def fromResourceIO[A](a: ResourceIO[A]): Eff[A] = StateT.liftF[ResourceIO, Env, A](a)
}
