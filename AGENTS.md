# Agent Guide

Shared, tool-agnostic instructions for any AI coding agent working in this repo.
This is the single source of truth — consumed by every editor that supports the
open `AGENTS.md` standard (e.g. Cursor) and by Claude Code via the `CLAUDE.md`
symlink. No tool-specific config is committed; nobody is forced onto a particular editor.

The sections below ("Engineering Rigor", "Completion Gates", "Rule Precedence")
always apply. The domain rules under [`agents/rules/`](agents/rules/) are larger and
context-specific — read the relevant one on demand when you touch matching files.

---

## Engineering Rigor

### Core Principle: Solve the actual problem, don't dodge it

1. **Analyze before workarounding** — investigate WHY something fails; don't jump to "use X instead" without understanding the root cause.
2. **Articulate precisely** — state what we're trying to achieve, what's blocking us, and the exact technical reason.
3. **Explore proper solutions first** — subclassing/wrapping, alternative constructors. Check source code. Workarounds are a last resort.
4. **Easy ≠ correct** — the right solution may require more code but preserves semantics.
5. **When the user pushes back** — STOP, re-read the requirement, ask if needed. Never repeat the rejected approach with minor variations.
6. **Ask before big changes** — rewriting a file or switching approaches requires user approval. Small incremental fixes don't.

### Response streams

`Remote.apply` returns an opaque `ResponseStream`. This rule applies to every remote, including `Failover`.

- Use `observeCompleted` for metrics and `merge` for concurrent responses.
- Use `collectSuccessful` or `tapSuccessful` with a byte limit for cache operations.
- Keep frame iteration inside `lobster.response`. Use `ResponseStream.perObject` for accumulation and `ResponseStream.Phase` for validation.
- If an operation is missing, add it to `ResponseStream`. Test interrupted responses and different chunk boundaries.
- Never expose raw frames through a conversion, a generic pipe, or a callback. Keep `TestStream` in test sources.

### Goal-Driven Execution

Transform vague tasks into verifiable goals:
- "Add validation" → write failing tests, then make them pass
- "Fix the bug" → write a failing test, then fix
- "Refactor X" → tests pass before and after

For multi-step tasks: `1. [Step] → verify: [check]`

**Strong success criteria → iterate autonomously. Weak/ambiguous → ask for clarification.**

### Anti-patterns
- ❌ "The simplest fix..." / "Pragmatically speaking..." / "From a different angle..." (dodging)
- ❌ Repeating the same workaround after pushback
- ❌ Calling a workaround "correct"

### Correct behavior
- ✅ "The root cause is X; let me fix it by Y."
- ✅ Trace through the code before concluding.
- ✅ Preserve invariants even when it requires more code.

---

## Completion Gates

A task is complete only after relevant verification passes.

### Scala tasks

When Scala code is changed, run all of:

```bash
sbt scalafmtAll Test/compile scalafmtAll
```

And also:
- Compile changed files/modules with Metals MCP compile tools when available.
- Report what was verified and what remains unverified.

### CUE tasks

When CUE is changed, run:

```bash
cue vet ./...          # or `mise run vet` for the polaris-scoped check
```

If the change affects the topology examples, regenerate and parse them
(`sbt Test/compile` regenerates `config/gen/*.toml`; `testOnly lobster.config.ExamplesParsingTest` parses them).

### Markdown / design doc tasks

When a markdown file under `polaris/docs/` is changed, run:

```bash
cue-extended lint <file.md>       # validate fenced CUE blocks
cue-extended lint-refs <file.md>  # validate cue:// URI references
```

### Non-Scala tasks

- Run the smallest relevant checks (lint/typecheck/tests) for touched areas.
- Do not claim "done" if checks were skipped; state why and what to run next.

### Completion signal

Before final handoff, provide:
1. What changed.
2. What was verified.
3. Any residual risk or follow-up.

---

## Rule Precedence

When rules overlap, apply this precedence (highest first):

1. Explicit user instruction in the current session.
2. Safety/integrity rules (**Engineering Rigor**, above).
3. Task completion gates (**Completion Gates**, compile/format/test verification).
4. Domain style rules (the files under [`agents/rules/`](agents/rules/)).
5. Operational convenience rules.

---

## Domain rules (read on demand)

Read the matching file before working in that area. They are kept out of this
always-on guide to avoid bloating every prompt.

| Rule | Read when you touch | Summary |
|------|---------------------|---------|
| [`agents/rules/scala3.md`](agents/rules/scala3.md) | `**/*.scala`, `*.sc` | Scala 3 style: strong types, no `var` in pure modules, `Sync.defer` for impurity, for-comp patterns, `given`/`using`, exhaustivity, collections. |
| [`agents/rules/cats-effect.md`](agents/rules/cats-effect.md) | Cats Effect 3 / fs2 code | Tagless final layering, `Resource` lifecycle, `Supervisor` for fibers, `Ref`/state, typed error handling, blocking & cancellation. |
| [`agents/rules/cue.md`](agents/rules/cue.md) | `polaris/**/*.cue`, `config/**/*.cue`, `cue.mod/**` | Embedding `{#Def, field: v}` vs unification `#Def & {field: v}` — when each applies and why. |
| [`agents/rules/polaris.md`](agents/rules/polaris.md) | `polaris/**`, `cue.mod/**`, `polaris.yaml` | Polaris navigation, the `lobster` package map, validation gates, index/search commands, CUE authoring conventions. |
