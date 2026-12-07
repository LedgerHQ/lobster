// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

// @what: one zone of a Braid. A set of keys, each with its parent link, its height and its value.
// @what: both zones of a Braid have this type. The implementations can differ, so each zone picks its storage.
// @invariant: `absorb` and `union` keep the class of `this`. Two classes meet through the trait methods only.
trait Zone[K, +A]:
  def keys: Set[K]
  def node(k: K): Option[Node[K, A]]
  def parent(k: K): Option[K]

  // @what: the keys whose parent is not in the zone.
  def roots: Set[K]

  // @what: the keys at one height. The join reads a newly sealed height with it, as geth's freezer reads all hashes at one number.
  def atHeight(h: Long): Set[K]

  def lowestHeight: Option[Long]
  def highestHeight: Option[Long]

  def only(ks: Set[K]): Zone[K, A]

  // @what: removes keys with no trace. They moved to the other zone, or they lost.
  def retire(ks: Set[K]): Zone[K, A]

  // @what: adds the keys of `that`, with their values mapped by `f`, and merges the values on a shared key.
  // @why: one method for `union` and for a move between two zones, so a zone with one fixed value type still implements it.
  def absorb[B >: A, C](that: Zone[K, C])(f: C => B)(using Merge[B]): Zone[K, B]

  final def union[B >: A](that: Zone[K, B])(using Merge[B]): Zone[K, B] = absorb(that)(identity)
