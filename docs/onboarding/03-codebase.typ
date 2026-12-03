#import "lib.typ": *

= Code Tour

== Boot Sequence

Understanding how Lobster starts is the fastest way to navigate the codebase. The chain is:

#block(
  width: 100%,
  inset: 10pt,
  fill: rgb("#f8fafc"),
  stroke: 0.5pt + rgb("#cbd5e1"),
  radius: 4pt,
)[
  `CLI args` → TOML file path → `config.parse(toml, sys.env)` → `LobsterDesc` → `SimpleInterpreter.runA` (or `MultiInterpreter.runA`) → `Remote` tree → two Ember HTTP servers started in parallel (proxy + admin)
]

The entry point `Lobster.run(args)` reads a TOML file, resolves environment variables at the _text_ level (before parsing), then compiles the configuration into a live routing tree. Two servers are created: the *proxy server* on port 8082 and the *admin server* on port 18082, started with `parTupled` so both run concurrently within a single `Resource[IO, _]`.

== The Interpreter: RemoteDesc → Remote

This is the most architecturally interesting part. The interpreter compiles a _declarative_ topology description into _effectful_ runtime behaviour.

=== The Eff monad stack

```scala
type Env    = Map[RemoteDesc.Ref, Remote]
type Eff[A] = StateT[ResourceIO, Env, A]
```

Why `StateT`? Because remotes can reference each other by name (`Ref`). When the interpreter encounters a `Ref("erigon-primary")`, it first checks `Env`: if already compiled, it reuses the existing `Remote`. Otherwise it compiles the referenced `RemoteDesc`, stores the result in `Env`, and continues. This is *memoization through state threading*.

Why `Resource`? Because `HttpRemote` instances own HTTP client connections and background health-check fibers. `Resource` ensures they are properly allocated at startup and released on shutdown.

=== Interpretation rules

Each `RemoteDesc` variant maps to a concrete `Remote`:

#grid(
  columns: (1fr, 1fr),
  column-gutter: 16pt,
  row-gutter: 4pt,
  [- `Endpoint` → `HttpRemote` + `Instrumented`],
  [- `LoadBalancer` → weighted round-robin],
  [- `FallBack` → primary/secondary on health],
  [- `Failover` → primary/secondary on RPC error],
  [- `Switch` → route by method name],
  [- `Rewrite` → rename methods before forwarding],
)

The result is a directed acyclic graph of `Remote` instances, each holding references to its children. The entire tree is built inside a single `Resource[IO, Remote]`; when the resource is released, all HTTP clients and background fibers are shut down.

=== Example: TOML → Remote tree

#block(breakable: false)[
  #let desc-box(label) = rect(
    fill: rgb("#dbeafe"), stroke: 1pt + rgb("#2563eb"), radius: 4pt,
    inset: (x: 8pt, y: 5pt),
    text(size: 8.5pt, font: "JetBrains Mono", label),
  )
  #let remote-box(label) = rect(
    fill: rgb("#dcfce7"), stroke: 1pt + rgb("#16a34a"), radius: 4pt,
    inset: (x: 8pt, y: 5pt),
    text(size: 8.5pt, font: "JetBrains Mono", label),
  )
  #let arrow-label(body) = text(size: 7.5pt, fill: luma(100), body)

  #align(center)[
    #block(width: 90%)[
      #grid(
        columns: (1fr, auto, 1fr),
        column-gutter: 12pt,
        align: (center, center, center),
        [
          #text(size: 8pt, weight: "bold", fill: rgb("#2563eb"))[RemoteDesc (config)]
          #v(6pt)
          #desc-box[FallBack]
          #v(2pt)
          #grid(columns: (1fr, 1fr), column-gutter: 4pt,
            align(center)[#text(size: 10pt)[↙]], align(center)[#text(size: 10pt)[↘]],
          )
          #v(-2pt)
          #grid(columns: (1fr, 1fr), column-gutter: 6pt,
            [#desc-box[Endpoint\ "erigon-1"]
             #align(center)[#text(size: 7pt, fill: luma(120))[primary]]],
            [#desc-box[Endpoint\ "erigon-2"]
             #align(center)[#text(size: 7pt, fill: luma(120))[secondary]]],
          )
        ],
        [
          #v(30pt)
          #text(size: 16pt, fill: rgb("#6b7280"))[⟹]
          #v(2pt)
          #arrow-label[SimpleInterpreter]
        ],
        [
          #text(size: 8pt, weight: "bold", fill: rgb("#16a34a"))[Remote (runtime)]
          #v(6pt)
          #remote-box[Fallback]
          #v(2pt)
          #grid(columns: (1fr, 1fr), column-gutter: 4pt,
            align(center)[#text(size: 10pt)[↙]], align(center)[#text(size: 10pt)[↘]],
          )
          #v(-2pt)
          #grid(columns: (1fr, 1fr), column-gutter: 6pt,
            [#remote-box[HttpRemote\ + health fiber]
             #align(center)[#text(size: 7pt, fill: luma(120))[primary]]],
            [#remote-box[HttpRemote\ + health fiber]
             #align(center)[#text(size: 7pt, fill: luma(120))[secondary]]],
          )
        ],
      )
    ]
  ]
]

== Configuration

Topologies are described in *TOML*. Environment variable substitution uses the syntax `${VAR}` and runs as a regex replacement on the raw text _before_ TOML parsing. The syntax `${VAR:-default}` is parsed but the default is *not* applied: any missing variable produces a `ConfigError.MissingVariables` error at startup regardless. Variable names are restricted to `[A-Z0-9_]+`.

```toml
[entrypoints.eth]
path = "/eth"

[remotes.erigon-primary]
type = "Endpoint"
uri  = "http://erigon-node-1:8545"
healthDesc = { type = "Periodic", period = "10s", action = { type = "CheckJrpc", request = { method = "eth_blockNumber" } } }

[remotes.eth-topology]
type     = "FallBack"
primary  = "erigon-primary"
fallback = "erigon-fallback"
```

Each `[entrypoints.*]` maps an HTTP path to a named remote. Remotes reference each other by name, forming the DAG that the interpreter compiles.

Key configuration knobs at the endpoint level: `timeout` (HTTP client), `healthDesc` (`AlwaysEnabled` / `AlwaysDisabled` / `Periodic(action, period)`), and `ignoreInvalidCert` for TLS. Global settings include `parsing` (Strict vs Lenient for JsonRPC version checks) and `telemetry` (OpenTelemetry on/off).

== Admin & Observability

Admin routes run on a *separate* Ember server (port 18082 by default). In multi-topology mode, each entrypoint path gets its own scoped health and flowchart endpoints (note: the root `/admin/flowchart` is only available in single mode):

#grid(
  columns: (1fr, 1fr),
  column-gutter: 16pt,
  row-gutter: 10pt,
  [- `GET /admin/probes/healthz`: liveness (always 200)],
  [- `GET /admin/probes/health`: readiness (503 if unhealthy)],
  [- `GET /admin/flowchart`: Mermaid diagram (single mode only)],
  [- `GET /<path>/admin/flowchart`: per-entrypoint (multi mode)],
)

The flowchart endpoint is particularly useful: it serves an HTML page with a live Mermaid rendering of the compiled topology tree. This is the fastest way to verify that a TOML configuration produces the expected routing structure.

Health checks use `Periodic` background fibers that poll backend nodes and expose an `IO[Boolean]` via a `Ref`. The readiness probe ORs all remote health checks: it returns 200 if _any_ backend is healthy.

== Build and Packaging

- `sbt assembly` → uber JAR at `target/lobster-uber.jar`
- `sbt Docker/stage` → Docker image based on `ghcr.io/ledgerhq/debian-jdk:21`, running as user `ledger` under `/app`
- Published to `ghcr.io/ledgerhq/lobster-standalone` and JFrog OCI (internal)
- Port 8082 is exposed in the Dockerfile; port 18082 (admin) is not exposed by default; Kubernetes probes reach it via pod-level networking

CI runs via `.github/workflows/release.yml`. Plugins: `sbt-buildinfo`, `sbt-scalafmt`, `sbt-assembly`, `sbt-dynver`, `sbt-native-packager`.
