<!--
SPDX-FileCopyrightText: 2025 Ledger SAS

SPDX-License-Identifier: Apache-2.0
-->

# 🦞 Lobster

*(Internal doc: https://polaris.aws.stg.ldg-tech.com/portals/lobster)*

**Lobster** is a JSON-RPC proxy server written in Scala 3. It proxies HTTP and WebSocket requests for blockchain nodes and JSON-RPC APIs. It provides routing, load balancing, failover, caching, backpressure, in-flight deduplication, and method rewriting.

## 🌟 Key Features

- **🎯 Routing**: Route requests by JSON-RPC method name (exact or regex) or by query parameter.
- **⚖️ Load Balancing**: Balance load across multiple backends with weighted round-robin.
- **🔄 Failover**: Switch backends on health failures (`FallBack`) or JSON-RPC errors (`JrpcFailover`).
- **📝 Method Rewriting and Filtering**: Rewrite method names and allow or deny methods with regex patterns.
- **⚡ Caching, Coalescing, and Backpressure**: Cache responses per method, deduplicate identical in-flight HTTP calls, and enforce token-bucket rate limits.
- **🔌 HTTP and WebSocket**: Proxy HTTP single or batch requests and WebSocket subscriptions.
- **🏥 Health Checks**: Probe backends periodically over HTTP, JSON-RPC, or WebSocket.
- **📊 Observability**: Export OpenTelemetry metrics and structured JSON logs.
- **🐳 Container Ready**: Deploy in Docker with declarative TOML configuration.
- **🎨 Visual Topology**: Show a Mermaid flowchart of each frontend topology.
- **🔁 JSON-RPC Version Translation**: Translate JSON-RPC 2.0 client requests to JSON-RPC 1.0 backends.
- **🚀 Scala 3 Stack**: Built on Cats Effect 3, fs2, and HTTP4s.

## 🏗️ Architecture

Lobster uses a composable architecture. You build a proxy configuration by combining remote types.

### Remote Types

| Type                 | Description                                                                   | Use Case                                   |
| -------------------- | ----------------------------------------------------------------------------- | ------------------------------------------ |
| **HttpEndpoint**     | Single HTTP JSON-RPC backend                                                  | Basic HTTP proxy target                    |
| **WsEndpoint**       | Single WebSocket JSON-RPC backend                                             | Subscriptions and WebSocket backends       |
| **LoadBalancer**     | Weighted round-robin across multiple remotes                                  | High availability and throughput           |
| **FallBack**         | Primary and secondary with health-based switching                             | Simple failover                            |
| **JrpcFailover**     | Replay requests on specific JSON-RPC error responses                          | Error recovery                             |
| **Switch**           | Route by method name (exact or regex)                                         | API aggregation                            |
| **QueryParamSwitch** | Route by HTTP or WebSocket query parameter value                              | Parameter-based routing                    |
| **Rewrite**          | Transform method names                                                        | API compatibility                          |
| **Instrumented**     | Emit OpenTelemetry metrics for a wrapped remote                               | Per-remote observability                   |
| **Cache**            | Response cache driven by `[cache]` policies, with in-flight HTTP deduplication | Reduce upstream cost, bursts, and latency  |
| **Backpressure**     | Rate-limit a guarded remote with a pluggable strategy (Token Bucket)          | Respect a provider quota                   |
| **Deny**             | Answer every method with `-32601 Method not found`                            | Allow only the branches of a `Switch`      |
| **MethodFilter**     | Allow or deny methods that match regex patterns (`-32601` otherwise)          | Block `debug_.*` or expose only `eth_.*`   |

## 🚀 Quick Start

### Standalone with TOML Configuration

1. **Build the JAR:**
   ```bash
   sbt assembly
   ```

2. **Create a configuration file (`proxy.toml`):**
   ```toml
   # Server configuration
   host = "0.0.0.0"
   port = 8082
   adminHost = "0.0.0.0"
   adminPort = 18082
   log = "INFO"
   telemetry = "Yes"

   # Backend nodes
   [remote.backends]
   node1 = { type = "HttpEndpoint", name = "node1", uri = "http://node1:8545" }
   node2 = { type = "HttpEndpoint", name = "node2", uri = "http://node2:8545" }

   [remote.backends.lb]
   type = "LoadBalancer"
   remotes = [
     { remote = "node1", weight = 1 },
     { remote = "node2", weight = 1 }
   ]

   # Frontend entrypoints
   [remote.frontends]
   "/" = { httpPath = "/", remote = "lb" }
   ```

3. **Run the proxy:**
   ```bash
   java -jar target/lobster-uber.jar proxy.toml
   ```

## JSON-RPC Version Compatibility

Lobster supports different JSON-RPC versions:

- **Clients**: Lobster accepts only **JSON-RPC 2.0** requests.
- **Backends**: Lobster proxies to HTTP backends that use **JSON-RPC 1.0** or **JSON-RPC 2.0**.
- **Translation**: When an `HttpEndpoint` sets `version = "V1"`, Lobster adds `"jsonrpc": "2.0"` to backend responses.

## 📝 TOML Configuration Examples

### Method-Based Routing

Route specific JSON-RPC methods to a dedicated archive node:

```toml
[remote.backends]
full_node    = { type = "HttpEndpoint", name = "full",    uri = "http://full-node:8545" }
archive_node = { type = "HttpEndpoint", name = "archive", uri = "http://archive-node:8545" }

[remote.backends.router]
type = "Switch"
default = "full_node"
remotes = [
  { name = "debug_traceTransaction", remote = "archive_node" },
  { name = "trace_block",            remote = "archive_node" }
]

[remote.frontends]
"/" = { httpPath = "/", remote = "router" }
```

### Health Checks and Fallback

When periodic health checks fail, switch to a backup endpoint:

```toml
[remote.backends.primary]
type = "HttpEndpoint"
name = "primary"
uri  = "http://primary:8545"
healthDesc = {
  type = "Periodic",
  period = "5s",
  action = { type = "CheckJrpc", request = { id = 1, method = "eth_blockNumber" } }
}

[remote.backends.backup]
type = "HttpEndpoint"
name = "backup"
uri  = "http://backup:8545"

[remote.backends.resilient]
type     = "FallBack"
primary  = "primary"
fallback = "backup"

[remote.frontends]
"/" = { httpPath = "/", remote = "resilient" }
```

### HTTP and WebSocket Frontend

Serve HTTP requests and WebSocket subscriptions from one frontend topology:

```toml
[remote.backends]
eth_http = { type = "HttpEndpoint", name = "eth-http", uri = "https://eth-mainnet.example.com/rpc" }
eth_ws   = { type = "WsEndpoint",   name = "eth-ws",   uri = "wss://eth-mainnet.example.com/rpc" }

[remote.backends.router]
type = "Switch"
default = "eth_http"
remotes = [
  { name = "eth_subscribe",   remote = "eth_ws" },
  { name = "eth_unsubscribe", remote = "eth_ws" }
]

[remote.frontends]
"/" = { httpPath = "/", wsPath = "/ws", remote = "router" }
```

## 🚀 Production Deployment

### Standalone Application

1. **Build the JAR:**
   ```bash
   sbt assembly
   ```

2. **Create `config.toml`:**
   ```bash
   cat > config.toml << 'EOF'
   host = "0.0.0.0"
   port = 8082
   log = "INFO"
   telemetry = "Yes"

   [remote.backends]
   backend = { type = "HttpEndpoint", name = "backend", uri = "http://backend:8545" }

   [remote.frontends]
   "/" = { httpPath = "/", remote = "backend" }
   EOF
   ```

3. **Run the proxy:**
   ```bash
   java -jar target/lobster-uber.jar config.toml
   ```

### Docker Deployment

1. **Create a `Dockerfile`:**
   ```dockerfile
   FROM eclipse-temurin:25-jre
   COPY target/lobster-uber.jar /app/lobster.jar
   COPY config.toml /app/config.toml
   EXPOSE 8082 18082
   CMD ["java", "-jar", "/app/lobster.jar", "/app/config.toml"]
   ```

2. **Build and run the container:**
   ```bash
   docker build -t my-lobster-proxy .
   docker run -p 8082:8082 -p 18082:18082 my-lobster-proxy
   ```

### Environment Variables

Lobster resolves `${ENV_VAR}` placeholders from the process environment at startup. If a referenced variable is unset, Lobster fails to start.

```toml
host = "0.0.0.0"
port = 8082
log = "${LOG_LEVEL}"

[remote.backends]
backend = { type = "HttpEndpoint", name = "backend", uri = "${BACKEND_URI}" }

[remote.frontends]
"/" = { httpPath = "/", remote = "backend" }
```

```bash
LOG_LEVEL=INFO BACKEND_URI=http://backend:8545 java -jar target/lobster-uber.jar config.toml
```

## 🌐 API Reference

### HTTP and WebSocket Endpoints

| Endpoint                      | Method | Port  | Description                                                           |
| ----------------------------- | ------ | ----- | --------------------------------------------------------------------- |
| `<httpPath>` (for example `/`) | POST  | Main  | JSON-RPC HTTP proxy endpoint (single and batch requests)              |
| `<wsPath>` (for example `/ws`) | GET   | Main  | JSON-RPC WebSocket upgrade endpoint (single requests and subscriptions) |
| `/admin/probes/health`        | GET    | Admin | Global health probe (200 if at least one frontend is healthy)         |
| `/admin/probes/healthz`       | GET    | Admin | Global liveness probe (always 200)                                    |
| `<path>/admin/probes/health`  | GET    | Admin | Per-frontend health probe (200 if healthy, 503 otherwise)             |
| `<path>/admin/probes/healthz` | GET    | Admin | Per-frontend liveness probe (always 200)                              |
| `<path>/admin/flowchart`      | GET    | Admin | Interactive Mermaid flowchart of the frontend topology                |

### TOML Configuration Reference

#### Server Configuration

```toml
host = "0.0.0.0"           # Main server host (default: 0.0.0.0)
port = 8082                # Main server port (default: 8082)
adminHost = "0.0.0.0"      # Admin server host (default: 0.0.0.0)
adminPort = 18082          # Admin server port (default: 18082)
log = "INFO"               # Log level: TRACE, DEBUG, INFO, WARN, ERROR (default: INFO)
telemetry = "Yes"          # Enable telemetry: Yes, No, LoadTest (default: Yes)
parsing = "Strict"         # Request parser mode: Strict, Lenient (default: Strict)
maxIncomingBatchSize = 1000 # Maximum JSON-RPC calls per incoming HTTP batch (default: 1000)
```

#### Remote Configuration Structure

```toml
[remote.backends]
my_endpoint = { type = "HttpEndpoint", name = "backend", uri = "http://backend:8545" }

[remote.backends.lb]
type = "LoadBalancer"
remotes = [
  { remote = "my_endpoint", weight = 1 }
]

[remote.frontends]
"/" = { httpPath = "/", remote = "lb" }
```

#### Frontend Configuration

Each entry in `[remote.frontends]` accepts these fields. You must set `httpPath`, or `wsPath`, or both.

| Field | Type | Default | Description |
| ----- | ---- | ------- | ----------- |
| `httpPath` | string | *(optional)* | HTTP URL path for this frontend |
| `wsPath` | string | *(optional)* | WebSocket upgrade URL path for this frontend |
| `remote` | RemoteDesc | *(required)* | Backend remote for this frontend |
| `logRpcError` | table | *(absent)* | Contains a `method` regex. When a node error matches, Lobster emits a `WARN` log (see [RPC Error Logging](#rpc-error-logging)). Example: `"^eth_call$\|^eth_sendRawTransaction$"`. |
| `exposeMetadata` | boolean | `false` | When `true`, Lobster adds `"__metadata": {"__lobster_origin": "<endpoint>"}` to responses |

#### Remote Types

- **HttpEndpoint**: `{ type = "HttpEndpoint", name = "...", uri = "...", [path = "..."], [authToken = "..."], [version = "V1"|"V2"], [healthDesc = {...}], [ignoreInvalidCert = false], [timeout = "..."] }`
- **WsEndpoint**: `{ type = "WsEndpoint", name = "...", uri = "...", [authToken = "..."], [healthDesc = {...}], [ignoreInvalidCert = false], [timeout = "..."] }`
- **LoadBalancer**: `{ type = "LoadBalancer", remotes = [{ remote = "...", weight = N }] }`
- **Switch**: `{ type = "Switch", remotes = [{ name = "method", remote = "..." }], default = "...", [healthMode = "AlwaysEnabled"|"AnyHealthy"|"AllHealthy"], [routing = "Exact"|"Regexp"] }`
- **QueryParamSwitch**: `{ type = "QueryParamSwitch", key = "...", remotes = [{ value = "...", remote = "..." }], default = "...", [healthMode = "AlwaysEnabled"|"AnyHealthy"|"AllHealthy"] }`
- **FallBack**: `{ type = "FallBack", primary = "...", fallback = "..." }`
- **JrpcFailover**: `{ type = "JrpcFailover", primary = "...", fallback = "...", [mode = "All"|"Any"], [nonFailoverErrorCodes = [...]] }` — replays JSON-RPC error responses on `fallback`, except codes in `nonFailoverErrorCodes` (empty by default).
- **Rewrite**: `{ type = "Rewrite", remote = "...", mapping = { "old_method" = "new_method" } }`
- **Instrumented**: `{ type = "Instrumented", name = "...", remote = "..." }`
- **Cache**: `{ type = "Cache", name = "...", remote = "..." }` — caches successful responses as the [`[cache]` policies](#response-cache) say, and deduplicates concurrent in-flight HTTP misses. Without a matching policy, it only deduplicates.
- **Backpressure**: `{ type = "Backpressure", name = "...", remote = "...", strategy = { type = "TokenBucket", capacity = N, refresh = { interval = "...", [time = "HH:MM:SS"], [zone = "..."] } } }`
- **Deny**: `{ type = "Deny" }` — as the `default` of a `Switch`, only the switch branches are allowed.
- **MethodFilter**: `{ type = "MethodFilter", mode = "Allow"|"Deny", methods = ["eth_.*", "net_version"], remote = "..." }` — each pattern is a regex that matches the full method name.
- **Ref**: `{ type = "Ref", name = "reference_name" }` or `"reference_name"`

#### RPC Error Logging

When a frontend sets `logRpcError`, Lobster emits a `WARN` log for matching backend errors. The error must come from a backend node, and the method must match the `method` regex.

The JSON log entry contains these flat fields:

| Field | Value |
| ----- | ----- |
| `message` | `"[<fingerprint>] <-x <uri> <method> id=<id> RPC error from node: <errorMessage>"` |
| `rpc.method` | JSON-RPC method name (for example `"eth_sendRawTransaction"`) |
| `rpc.errorCode` | JSON-RPC `error.code` (for example `-32000`) |
| `rpc.errorMessage` | JSON-RPC `error.message` string |
| `user_agent.name` | Matched caller name from `userAgents` (or `"other"`, or `"unknown"`) |

Example:

```toml
[remote.frontends]
"/eth" = {
  httpPath = "/eth",
  remote = "mainnet",
  logRpcError = { method = "^eth_sendRawTransaction$|^eth_call$" }
}
```

#### Response Cache

A `Cache` remote says where in the topology responses are cached. The `[cache]` section says what is cached, for how long, and where it is stored. It has the same `connectors` and `policies` as [eRPC](https://docs.erpc.cloud/config/database/evm-json-rpc-cache).

```toml
[[cache.connectors]]
id = "mem"                            # default: "cache-<driver>"
driver = "memory"
memory = { maxTotalSize = "256MB" }   # default: 64 MiB

[[cache.policies]]
connector = "mem"
methods = ["eth_blockNumber", "eth_gasPrice"]
ttl = "1s"

[[cache.policies]]
connector = "mem"
methods = ["eth_getBlockByNumber"]
params = ["latest"]                   # only when the first param is "latest"
ttl = "1s"

[[cache.policies]]
connector = "mem"
methods = ["eth_getBlockByHash"]
ttl = "1h"
```

| Policy field | Default | Meaning |
| --- | --- | --- |
| `connector` | required | `id` of the connector that stores the response |
| `methods` | `[".*"]` | Regexes for the method name. One of them must match |
| `params` | `[]` | One regex per positional param. Params without a regex are ignored. An object matches when each of its keys matches |
| `empty` | `"ignore"` | What to do with an empty result (`[]`, `{}`, `""`): `ignore`, `allow` or `only` |
| `appliesTo` | `"both"` | Use the policy for reads (`get`), writes (`set`) or `both` |
| `minItemSize`, `maxItemSize` | none | Limits on the size of the JSON-RPC response, such as `"100KB"` |
| `ttl` | `"0s"` | Lifetime of the entry. `"0s"` means no expiry |

As in `MethodFilter`, a regex must match the whole text. In `params`, a missing param is an empty text, so `""` matches it.

A response is written to every policy that matches. A read asks the connectors in the order of the policies, and the first hit wins. A call that no policy matches is not stored: it only gets in-flight deduplication.

> **Warning:** Lobster does not check that a policy is safe. `methods = [".*"]` with a long `ttl` also freezes `latest` and `eth_blockNumber`.

##### Share the cache between instances

The `postgresql` driver stores the responses in a Postgres table, so all the Lobster instances with the same database share them.

```toml
[cache]
network = "evm:1"                     # required with postgresql

[[cache.connectors]]
id = "db"
driver = "postgresql"

[cache.connectors.postgresql]
connectionUri = "postgresql://lobster@db.example.com:5432/lobster?sslmode=require"

[[cache.policies]]
connector = "db"
methods = ["eth_getBlockByHash"]
ttl = "1h"
```

| Field | Default | Meaning |
| --- | --- | --- |
| `connectionUri` | required | Without a password in the URI, Lobster reads `PGPASSWORD` |
| `table` | `"lobster_cache"` | Table name. Lobster creates the table if it does not exist |
| `minConns`, `maxConns` | `4`, `32` | Connections of **each** instance |
| `initTimeout` | `"5s"` | Time to open a connection and create the table |
| `getTimeout` | `"1s"` | The most time that a read can add to a request |
| `setTimeout` | `"2s"` | Time for a write. Writes run in the background |
| `skipSchemaSetup` | `false` | Use an existing table. Lobster does not create it and does not delete expired rows |

`network` names the chain, for example `evm:1`. It is part of the key, so instances for different chains can share a table. Two chains with the same `network` and the same `Cache` name would read each other's responses.

Lobster does not need the database to start or to serve requests. When the database is slow or down, reads are misses and writes are dropped. Lobster then tries to connect again every 1 to 10 seconds.

Lobster deletes expired rows every 5 minutes. Rows without a `ttl` stay until you delete them, and nothing limits the size of the table. The table is `UNLOGGED`: Postgres empties it after a crash and does not replicate it. If PgBouncer runs in transaction mode, add `prepareThreshold=0` to the URI.

To read from memory first, add a `memory` connector and put its policy before the `postgresql` policy. A hit in Postgres is not copied to memory.

##### Differences from eRPC

A policy has `methods`, a list of regexes, instead of one `method` with the pattern syntax of eRPC. There is no `finality`. `network` is one value for the whole `[cache]` section, not a policy field. The drivers are `memory` and `postgresql`, and a memory connector has no `maxItems`. The `postgresql` table has other columns than the table of eRPC, so the two cannot share one, and there is no `compression` setting. eRPC decides per method which results are empty, and it applies the size limits to `result` only.

The cache key is `(name, method, params, metadata)`, where `name` is the name of the `Cache` remote and `metadata` holds the query parameters. `name` must be unique across all `Cache` remotes: Lobster rejects a configuration with duplicates. Lobster does not cache error responses, `result: null`, or responses larger than `maxTotalSize`. It also skips calls with duplicate JSON-RPC IDs in a batch.

Concurrent identical HTTP misses on a `Cache` remote share one in-flight upstream fetch (`Singleflight` backed by `ReplayTopic`) and populate the cache once at `BodyEnd`, eliminating both duplicate upstream bursts and duplicate response buffering. WebSocket requests pass through without coalescing.

**Migration:** `ttl` on a `Cache` remote and `[cache].maxBytes` are removed, and Lobster refuses to start with them. Move each `ttl` to a policy. For `ttl = "0s"`, just remove the field.

#### Backpressure

A `Backpressure` remote guards one inner remote with a pluggable admission strategy. Each incoming request debits one token per JSON-RPC call, all-or-nothing. A batch of N calls needs N tokens. If fewer tokens remain, Lobster rejects the whole batch.

When the strategy admits a request, Lobster forwards it to the guarded remote. When the strategy refuses a request, Lobster does not call upstream. Instead, Lobster returns a JSON-RPC error (`code -32005`, `"Lobster rate limit exhausted"`) for each call. The error `data` object contains these fields:

| `data` field | Meaning |
| ------------ | ------- |
| `limit`      | Total quota for the window (bucket `capacity`) |
| `resetAt`    | UNIX timestamp (seconds) of the next quota refill |
| `retryAfter` | Seconds until the next quota refill |

The baseline strategy is `TokenBucket`. A background fiber resets the token count to `capacity` on a schedule. The `type` discriminator supports new strategies without changing the `Backpressure` node.

```toml
[remote.backends.guarded]
type   = "Backpressure"
name   = "guarded"
remote = "paid_node"

[remote.backends.guarded.strategy]
type     = "TokenBucket"
capacity = 100000          # tokens per refill window

[remote.backends.guarded.strategy.refresh]
interval = "24h"           # refill spacing — must be <= 1 day
time     = "00:00:00"      # optional wall-clock anchor (default: phased to process start)
zone     = "Europe/Paris"  # optional named zone for `time` (default: UTC)
```

**Refill schedule.** The bucket refills on a wall-clock grid spaced `interval` apart. The `time` field (in `zone`) sets the phase of the grid. Only `time mod interval` is significant. The first refill is always at most one `interval` away. If `time` is absent, the grid aligns to process startup. Lobster rejects `interval` values greater than 1 day at parse time.

| `interval` | `time`   | Refills at                         | First refill         |
| ---------- | -------- | ---------------------------------- | -------------------- |
| `24h`      | `00:00`  | Once daily at midnight             | Next midnight (≤24h) |
| `1h`       | `00:30`  | `:30` past every hour              | Next `:30` (≤1h)     |
| `5m`       | `00:00`  | Clock 5-min marks (`:00,:05,:10…`) | Next mark (≤5m)      |
| `5m`       | `00:02`  | Phase-shifted (`:02,:07,:12…`)     | Next mark (≤5m)      |
| `5m`       | *absent* | Every 5m from process start        | Startup + 5m         |

Because only `time mod interval` matters, `00:00` and `00:05` define the same schedule for a 5-minute interval. You can align refills to a provider quota reset at midnight in a given timezone.

> **Note:** A `Cache` outside a `Backpressure` (`Cache → Backpressure → HttpEndpoint`) serves cache hits before spending tokens. Only upstream misses consume quota.

## ✅ Configuration Validation

The `toml-verif` tool validates TOML configuration files without starting the server. Put configuration files in `toml-verif/deposit/`.

```bash
# Validate all .toml files in toml-verif/deposit/
sbt "tomlVerif/run"

# Validate a single file in toml-verif/deposit/
sbt "tomlVerif/run example.toml"
```

The tool replaces `${ENV_VAR}` placeholders with a dummy value before validation. If a file is invalid, the tool prints `[FAIL]` with the error location and exits with a non-zero code.

## 📊 Monitoring and Observability

### Metrics

Remote instruments carry a `remote.name` attribute. `Instrumented` nodes also add a `layer` attribute (`frontend` or `backend`). Server instruments (`lobster_incoming_*` and `lobster_ws_*`) carry `user_agent.name` instead.

| Metric | Type | Extra attributes | Meaning |
|--------|------|------------------|---------|
| `lobster_remote_health` | gauge | — | Health of the remote (0 or 1) |
| `lobster_remote_batch_number` | counter | `status`, `error.class` | Network round trips |
| `lobster_remote_batch_duration` | histogram | — | Round trip time in milliseconds |
| `lobster_remote_request_number` | counter | `method`, `success` | JSON-RPC calls that a remote answered |
| `lobster_incoming_request_number` | counter | `user_agent.name` | Requests received before routing |
| `lobster_incoming_batch_rejected_number` | counter | `method`, `user_agent.name` | JSON-RPC calls in batches over `maxIncomingBatchSize` |
| `lobster_remote_response_bytes` | histogram | `method` | Distribution of JSON-RPC response sizes in bytes (`frontend` layer only; 7 compact buckets up to 8 MiB) |
| `lobster_remote_cache_hit_number` | counter | `method`, `outcome` | `Cache` lookups, split by `outcome` (`hit`, `coalesced`, `miss`) |
| `lobster_backpressure_tokens_available` | gauge | — | Tokens left in a `Backpressure` bucket |
| `lobster_backpressure_rejected_number` | counter | `method` | JSON-RPC calls rejected by `Backpressure` |
| `lobster_remote_http_ttfb` | histogram | — | Time to first byte from the remote |
| `lobster_remote_http_inflight` | upDownCounter | — | Connections checked out of the pool |
| `lobster_ws_clients` | gauge | `user_agent.name` | Connected WebSocket clients |
| `lobster_ws_connection_duration` | histogram | `user_agent.name`, `close_reason` | WebSocket connection duration in seconds, recorded on close |
| `lobster_ws_connection_notifications` | histogram | `user_agent.name`, `close_reason` | Notifications sent to a WebSocket client, recorded on close |

Each metric counts one thing only. Per-method traffic is a sum of disjoint parts:

- `lobster_remote_request_number` counts calls that a remote answered.
- `lobster_remote_cache_hit_number{outcome="hit"|"coalesced"|"miss"}` counts each `Cache` lookup exactly once: `hit` (answered from the cache), `coalesced` (follower served from an in-flight fetch without an extra upstream call), or `miss` (sent upstream). A `Cache` does not report to `lobster_remote_request_number`.
- `lobster_backpressure_rejected_number` counts calls that `Backpressure` rejected before any remote saw them.

### Caller Identification

Lobster reads the `User-Agent` header on each frontend HTTP request and WebSocket upgrade. The `userAgents` list in the configuration maps headers to client names. Lobster tests patterns in order and uses the first match. Put specific patterns before generic ones.

An unlisted client gets `other`. A missing header gets `unknown`. Without `userAgents`, every client with a header gets `other`.

A `pattern` is a regex searched in the raw header. Anchor it with `^`, and use `(?i)` to ignore case. A `name` uses lowercase letters, digits, `.`, `_`, or `-`, and cannot be `unknown` or `other`. Lobster validates both fields at startup. At `DEBUG` level, Lobster logs the raw header of each `other` client.

```toml
userAgents = [
  { name = "node-fetch", pattern = "^node-fetch/" },
  { name = "node",       pattern = "^node" },          # after node-fetch, or it hides it
  { name = "browser",    pattern = "^Mozilla/" },
]
```

Names come from the configuration, never from requests, so metric cardinality stays bounded. Lobster adds `user_agent.name` to request logs and to `lobster_incoming_request_number`, `lobster_incoming_batch_rejected_number`, and `lobster_ws_*`. Lobster omits it from `lobster_remote_request_number` to avoid multiplying per-method series. Lobster does not store raw `User-Agent` values.

## Acknowledgments

Special thanks to [@vbergeron](https://github.com/vbergeron) for his major contributions to the architecture of Lobster.
