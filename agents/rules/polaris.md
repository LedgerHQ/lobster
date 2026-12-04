# Polaris — Navigation and CUE authoring

> **Applies to:** `polaris/**`, `cue.mod/**`, `polaris.yaml`. Read when working in the Polaris knowledge base.

## When

Writing or reading CUE files in `polaris/`, querying the Polaris index, validating after edits, adding a new concept to the data model.

## Never

- Never edit a `.cue` file without re-running `cue vet ./polaris/... -c` — that is the compile-checked guarantee.
- Never guess where a CUE path is defined — use `mise exec -- cue-extended where -dir polaris '<path>' ./...`.
- Never duplicate a type definition between `ws-phase2.cue` and `ws-phase2-example.cue` — they share the same `lobster` package.

## Package map

| Package | Directory | Top-level expressions |
|---------|-----------|----------------------|
| `lobster` | `polaris/components/lobster/` | `#LobsterConfig`, `#Remote`, `#Topology`, `#TopologyMermaid`, core config schemas |
| `remotes` | `polaris/kb/remotes/` | `remotesCatalog` (`remotes.gen.cue`), `remoteGuides` (`remotes.cue`), `remoteChecks` (`remotes.rules.cue`) |
| `server` | `polaris/kb/server/` | `serverCatalog` (`server.gen.cue`), `serverChecks` (`server.rules.cue`) |
| `portal` | `polaris/portal/` | `portal` (`portal.cue`), routes, components, reviewed prose |

CUE module: `ledger.com/lobster` (defined in `cue.mod/module.cue`).

## Quality gate

Always run after editing:

```bash
mise run vet          # cue vet ./polaris/... -c && cue vet -c ./config
mise run cue:fmt      # cue fmt ./polaris/... ./config
mise run docs:gen     # polaris gen (regenerates polaris/kb/*/*.gen.cue)
mise run docs:check   # polaris gen --check
```

## Query patterns

### Inspect a value

```bash
cd polaris/components/lobster
cue export . -e protocolMatrix --out json | jq '.'
cue export . -e wsMetrics --out json | jq '[.[].name]'
cue export . -e implementationSteps --out json | jq '[.[] | {n, title}]'
cue export . -e _examples --out json | jq 'keys[]'
```

### Search the Polaris index

```bash
# Rebuild index after edits
mise run polaris:index   # polaris index --refresh ./polaris/...

# Semantic queries
mise exec -- polaris search "subscription dedup topic"
mise exec -- polaris search "reconnect transparent upstream"
mise exec -- polaris search "slow consumer policy"
```

### Polaris MCP server (preferred for agents)

The repo registers a `polaris` MCP server in `.mcp.json` (stdio, launched via
`mise exec -- polaris mcp` so the pinned `0.7.0` is used). Prefer its tools over
shelling out — they run against the on-disk `.polaris-index`:

| Tool | Use |
|------|-----|
| `init` | open a search session (returns a `session_id` used by the others) |
| `search` | ranked full-text query; hits carry `cue://` URIs + clickable locations. Already-seen hits are suppressed per session — pass `reset_seen=true` to start over |
| `locate` | resolve a `cue://` selector to its conjunct sites |
| `xref_value` / `xref_graph` | find a value across packages / build the link graph |
| `packages_list` | list CUE packages and their top-level field shape |
| `index_refresh` | rebuild the index (equivalent to `mise run polaris:index`) |
| `close` | release the session's bleve handle |

### Locate a CUE path (source locator)

```bash
mise exec -- cue-extended where -dir polaris 'combinatorRules' ./...
mise exec -- cue-extended where -dir polaris '_examples.sc4_ws_ws_subscription_dedup' ./...
```

## Adding a concept to the data model

1. Open `polaris/components/lobster/ws-phase2.cue`.
2. Declare the type `#MyNewType: {...}` and its concrete value.
3. Add a matching scenario to `ws-phase2-example.cue` if relevant.
4. Verify: `mise run vet && mise run polaris:index`.

## CUE authoring conventions

- `#PascalCase` for type definitions, `camelCase` for values.
- Files share the `lobster` package — do not re-declare a type across files.
- Use `[...#Type]` for open lists, `[#Type, #Type]` for fixed tuples.
- Prefer embedding `{#Def, field: v}` over unification `#Def & {field: v}` for *value construction* (see `cue.md`).
- The `@experiment(try)` attribute is required at the top of each file (used by `cue-extended lint`).
