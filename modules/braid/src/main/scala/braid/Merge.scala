// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

// @what: the merge of two values for one key.
// @why: no law. settle and gaps never read a value, so the structure stays a lattice for any merge.
trait Merge[A]:
  def merge(a: A, b: A): A

object Merge:
  given unit: Merge[Unit] = (_, _) => ()

  // @what: the merge of the sealed values of a `Strand`. A zone of Nothing holds no value, so it is never called.
  given nothing: Merge[Nothing] = (a, _) => a
