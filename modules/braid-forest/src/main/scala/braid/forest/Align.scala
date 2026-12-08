// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid.forest

import braid.Absorb
import braid.Braid
import braid.Merge
import braid.join

// @what: the value of one key in an aligned Braid. The key holds a value on the left side, the right side, or both.
enum These[+A, +B] derives CanEqual:
  case Left(a: A)
  case Right(b: B)
  case Both(a: A, b: B)

  def left: Option[A] = this match
    case Left(a)    => Some(a)
    case Both(a, _) => Some(a)
    case Right(_)   => None

  def right: Option[B] = this match
    case Right(b)   => Some(b)
    case Both(_, b) => Some(b)
    case Left(_)    => None

  def bimap[C, D](f: A => C, g: B => D): These[C, D] = this match
    case Left(a)    => Left(f(a))
    case Right(b)   => Right(g(b))
    case Both(a, b) => Both(f(a), g(b))

  def swap: These[B, A] = this match
    case Left(a)    => Right(a)
    case Right(b)   => Left(b)
    case Both(a, b) => Both(b, a)

object These:

  // @what: the union of the sides. A side that both values hold keeps the first value.
  // @invariant: `align` meets each side of a key once, as a settled Braid holds each key once. So no side is dropped.
  given merge[A, B]: Merge[These[A, B]] = (x, y) =>
    (x, y) match
      case (Left(a), Right(b))     => Both(a, b)
      case (Left(a), Both(_, b))   => Both(a, b)
      case (Right(b), Left(a))     => Both(a, b)
      case (Right(b), Both(a, _))  => Both(a, b)
      case (Left(_) | Right(_), _) => x
      case (Both(_, _), _)         => x

  // @what: a key that moves to the sealed zone converts each side with the conversion of that side.
  given absorb[O1, O2, S1, S2](using l: Absorb[O1, S1], r: Absorb[O2, S2]): Absorb[These[O1, O2], These[S1, S2]] =
    _.bimap(l.toSealed, r.toSealed)

extension [K, S1, O1](a: Braid[K, S1, O1])

  // @what: the outer zip. Every key of both Braids, settled as `join` settles it, with the value of each side.
  // @what: the empty Braid is the neutral element, and `join` is `align` with each `Both` merged.
  // @invariant: the inputs of `join`. All sealed blocks lie on one chain (Q1). A pairwise check does not prove it.
  // @ref: [[AlignLawsTest]]
  def align[S2, O2](b: Braid[K, S2, O2])(using Absorb[O1, S1], Absorb[O2, S2]): Braid[K, These[S1, S2], These[O1, O2]] =
    val l = a.bimap[These[S1, S2], These[O1, O2]](These.Left(_), These.Left(_))
    val r = b.bimap[These[S1, S2], These[O1, O2]](These.Right(_), These.Right(_))
    l.join(r)
