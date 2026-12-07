// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

package braid

// @what: one block of a zone: its parent link, its height and its value.
final case class Node[K, +A](parent: K, height: Long, value: A)
