# CUE — Embedding vs Unification

> **Applies to:** CUE sources (`polaris/**/*.cue`, `config/**/*.cue`, `cue.mod/**`). Read when authoring CUE.

Two ways to combine a definition with field values exist in CUE. They are **not equivalent** and pick different roles.

```cue check
#Form: {
	unification: {
		syntax: "(#Def & {field: v}).out"
		role:   "type intersection — `&` narrows the value against `#Def`"
		use:    "type extensions, schema definitions, wildcard patterns"
	}
	embedding: {
		syntax: "{#Def, field: v}.out"
		role:   "struct literal embedding `#Def` as one conjunct, then read `.out`"
		use:    "value construction inside comprehensions — terser, no parens"
	}
}
```

## Typo safety — what `cue vet -c` actually catches

Both forms are equivalent **for our typical usage** (def with computed output read downstream):

| Scenario | Unification rejects typo? | Embedding rejects typo? |
|---|---|---|
| Open `#Def`, output `.ddl` consumed downstream | yes (via non-concrete output) | yes (same — non-concrete output) |
| `close({...})` def, typo'd extra field, never consumed | yes (`field not allowed`) | no (silent — embedding doesn't close) |
| `#Def` definition, typo'd extra field, never consumed | yes | no |

In practice the distinction only bites when **all three** hold: (1) the def is closed, (2) the typo is on an *extra* field rather than a misnaming of a required one, (3) the result is never read. Our `tables`/`views`/`mvs` comprehensions consume `.ddl` immediately — both forms catch typos via non-concrete propagation.

**Conclusion:** in *value-construction-then-read* contexts, prefer embedding for terseness. The "embedding hides typos" lore from older CUE discussions does not apply when the output is consumed.

## Closedness escape hatch — function-like patterns

When applying a "schema-as-function" to a typed instance, embedding is **mandatory**, not stylistic. Unification fails:

```cue reset
@experiment(aliasv2)

package example

#Input: {a: uint, b: uint}

input: #Input
input: {a: 1, b: 2}

#Output: {
	#Input
	c: self.a + self.b
}

// ❌ res: #Output & input  → "res.c: field not allowed"
//    `input: #Input` closes input to {a, b}; & propagates closedness;
//    #Output adds c → conflict.

// ✅ res: {#Output, input}
//    Outer literal is open; embeddings contribute fields without
//    propagating closedness to the literal. c is computed.
```

Why: `&` is strict intersection (closedness preserved on both sides). Struct-literal embedding wraps embeddings in a fresh open container — the container's openness wins.

The self-reference on `#Output` is also mandatory here: `c: a + b` would not vet because `a` and `b` only enter the struct via embedding, and lexical resolution doesn't see post-unification fields. Refer to the enclosing struct with `self` (`@experiment(aliasv2)`, which replaces the old self-alias `Out=`) and use `self.a + self.b`.

This pattern replaces the verbose function form `(#f & {in: input}).out` for cases where the input already exists as a top-level value.

## Default

Inside a `for k, v in ... { (k): ... }` comprehension that **constructs a value of type `#Def`** with one or two fields filled in, prefer the embedding form:

```cue no-vet
tables: {
	for k, v in archive {(k): {#_renderTable, table: v}}
	for k, v in explorer {(k): {#_renderTable, table: v}}
}
```

Reads as: *"`tables[k]` IS-A `#_renderTable` with `table: v`"*. Single-line, the keyed entry pairs naturally with its def.

The unification form works equivalently here, but is noisier:

```cue no-vet
// Equivalent, more verbose — prefer embedding above for value construction.
tables: {
	for k, v in archive {
		(k): #_renderTable & {table: v}
	}
}
```

## When to keep `&`

Use unification when the **shape carries the meaning of the line**, not just a value:

| Context | Example | Why `&` |
|---|---|---|
| Type extension | `#ExplorerTxRow: #ExplorerTxBase & {orderBy: [...]}` | Defining a new type derived from another |
| Wildcard pattern | `[Name=_]: #Table & {name: Name}` | Schema constraint on a map's values |
| Field-level constraint | `roles: #Enum8Column & {enumValues: ...}` | Narrowing one field's type |
| Disjunction narrowing | When a def is `#A | #B | #C` and only `&` resolves the variant | Embedding is ambiguous |

## Anti-patterns

```cue no-vet
// ❌ Unification stretched across 3 lines for a single-field construction
tables: {
	for k, v in archive {
		(k): #_renderTable & {table: v}
	}
}

// ✅ Embedding, single-line, reads top-to-bottom
tables: {
	for k, v in archive {(k): {#_renderTable, table: v}}
}
```

```cue no-vet
// ❌ Embedding when defining a derived type — the `&` carries meaning
#ExplorerTxRow: {#ExplorerTxBase, orderBy: ["block_number", "tx_index"]}

// ✅ Unification — this IS a type-level extension, not value construction
#ExplorerTxRow: #ExplorerTxBase & {
	orderBy: ["block_number", "tx_index"]
}
```

## Reference

- CUE docs: [Unification](https://cuelang.org/docs/tour/basics/unification)
- StackOverflow: [Unification vs embedding for function-like patterns](https://stackoverflow.com/questions/79650349/)
