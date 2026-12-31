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
- **⚡ Caching, Coalescing, and Backpressure**: Cache responses in memory or PostgreSQL, deduplicate identical in-flight HTTP calls, and enforce token-bucket rate limits.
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
| **Cache**            | TTL-bounded response cache with in-flight HTTP deduplication (`ttl = "0s"` for dedup only) | Reduce upstream cost, bursts, and latency  |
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
   name = "lb"
   strategy = { type = "WeightedRoundRobin" }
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
name = "router"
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
name     = "resilient"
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
name = "router"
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

### Backend Authentication

An `HttpEndpoint` or a `WsEndpoint` sends `authToken` in the `Authorization` header of each backend request, health check, and WebSocket handshake.

| `authToken`        | Header sent                     |
| ------------------ | ------------------------------- |
| `"Bearer <token>"` | `Authorization: Bearer <token>` |
| `"Basic <base64>"` | `Authorization: Basic <base64>` |
| empty or absent    | no header                       |

`<base64>` is the base64 of `user:password`. Keep secrets out of the file with an environment variable:

```toml
[remote.backends]
api = { type = "HttpEndpoint", name = "api", uri = "https://api.example.com/rpc", authToken = "Bearer ${API_TOKEN}" }
```

Lobster fails to start if `authToken` is not `<scheme> <credentials>` (for example a bare base64 value, or `Bearer ${API_TOKEN}` with an empty `API_TOKEN`) or contains control characters. Lobster does not forward the `Authorization` header of the client.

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
maxResponseBufferBytes = 67108864 # Buffer limit per JSON-RPC response (default: 64 MiB)
exposeUpstreamHeader = false # Include the endpoint name in single HTTP responses
```

`maxResponseBufferBytes` limits how many bytes Lobster buffers **per JSON-RPC response object** (1 to 2,147,483,647 bytes).
Lobster resets the byte count for each response in a batch. This setting does not cap total memory use for the batch.

With the default 64 MiB limit, 100 responses of 10 MiB each are all within the limit.
A single 70 MiB response exceeds it.

The cache has a separate storage budget. Lobster can stream larger responses without caching them.
If an error exceeds the limit, `Failover` forwards the original error without retrying.
If Lobster must buffer a batch response until it finds the ID, exceeding the limit fails that call.

When several calls in one HTTP batch share a cache key, `Cache` can send one request to the node.
If the response exceeds the replay limit, the first call still receives the response.
Each duplicate receives a JSON-RPC error with its own ID. `Cache` does not repeat the upstream request.

#### Upstream response header

With `exposeUpstreamHeader = true`, all HTTP frontends expose the endpoint name to clients. For example, `X-Lobster-Upstream: eth-primary`.
After failover, the header identifies the endpoint that supplied the final response. A cache hit retains the original endpoint name.
Lobster omits the header for batches, local errors, and responses without a known endpoint.
The header requires a nonempty name with visible ASCII characters and no spaces.
The setting leaves JSON-RPC bodies and WebSocket messages unchanged.

**Migration:** Remove `exposeMetadata` from each frontend. Lobster no longer adds `__metadata.__lobster_origin` to the response body.
If all HTTP clients can see endpoint names, set `exposeUpstreamHeader = true` at the top level.
Read `X-Lobster-Upstream` from the HTTP response.

#### Remote Configuration Structure

In TOML, every remote definition requires a `name`, including inline remotes. The backend key identifies the target of a reference.
For example, `"my_endpoint"` refers to the remote named `"backend"` below.

In CUE, `#Topology` uses the backend key as the default `name`. An explicit `name` takes precedence.

**Migration:** Before you upgrade, add missing names to inline remotes and hand-written TOML definitions. Keep string references unchanged.

```toml
[remote.backends]
my_endpoint = { type = "HttpEndpoint", name = "backend", uri = "http://backend:8545" }

[remote.backends.lb]
type = "LoadBalancer"
name = "lb"
strategy = { type = "WeightedRoundRobin" }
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

#### Remote Types

- **HttpEndpoint**: `{ type = "HttpEndpoint", name = "...", uri = "...", [path = "..."], [authToken = "..."], [version = "V1"|"V2"], [healthDesc = {...}], [ignoreInvalidCert = false], [timeout = "..."] }`
- **WsEndpoint**: `{ type = "WsEndpoint", name = "...", uri = "...", [authToken = "..."], [healthDesc = {...}], [ignoreInvalidCert = false], [timeout = "..."] }`
- **LoadBalancer**: `{ type = "LoadBalancer", name = "...", strategy = { type = "WeightedRoundRobin" }, remotes = [{ remote = "...", weight = N }] }`
- **Switch**: `{ type = "Switch", name = "...", remotes = [{ name = "method", remote = "..." }], default = "...", [healthMode = "AlwaysEnabled"|"AnyHealthy"|"AllHealthy"], [routing = "Exact"|"Regexp"] }`
- **QueryParamSwitch**: `{ type = "QueryParamSwitch", name = "...", key = "...", remotes = [{ value = "...", remote = "..." }], default = "...", [healthMode = "AlwaysEnabled"|"AnyHealthy"|"AllHealthy"] }`
- **ParamSwitch**: `{ type = "ParamSwitch", name = "...", path = "$[0]", remotes = [{ value = "...", remote = "..." }], default = "..." }`
- **FallBack**: `{ type = "FallBack", name = "...", primary = "...", fallback = "..." }`
- **JrpcFailover**: `{ type = "JrpcFailover", name = "...", primary = "...", fallback = "...", [mode = "All"|"Any"], [nonFailoverErrorCodes = [...]] }` — replays JSON-RPC error responses on `fallback`, except codes in `nonFailoverErrorCodes` (empty by default).
- **Rewrite**: `{ type = "Rewrite", name = "...", remote = "...", mapping = { "old_method" = "new_method" } }`
- **Instrumented**: `{ type = "Instrumented", name = "...", remote = "..." }`
- **Cache**: `{ type = "Cache", name = "...", remote = "...", store = "memory", ttl = "60s" }` — reuses successful responses and combines identical concurrent HTTP requests.
- **Backpressure**: `{ type = "Backpressure", name = "...", remote = "...", strategy = { type = "TokenBucket", capacity = N, refresh = { interval = "...", [time = "HH:MM:SS"], [zone = "..."] } } }`
- **OutlierDetection**: `{ type = "OutlierDetection", name = "...", remote = "..." }`
- **Deny**: `{ type = "Deny", name = "..." }` — as the `default` of a `Switch`, only the switch branches are allowed.
- **MethodFilter**: `{ type = "MethodFilter", name = "...", mode = "Allow"|"Deny", methods = ["eth_.*", "net_version"], remote = "..." }` — each pattern is a regex that matches the full method name.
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

Each `Cache` reads from a named store in `remote.stores` and sends misses to `remote`.
Only caches can access a store. Frontends and other remotes cannot call it directly.
If the store fails or becomes unhealthy, `Cache` sends requests upstream. A failed write does not change the client response.

```toml
[remote.stores.memory]
strategy = { type = "Memory", maxBytes = 1073741824 }
backpressure = { maxConcurrent = 64 }

[remote.backends]
node = { type = "HttpEndpoint", name = "node", uri = "http://node:8545" }
cached_node = { type = "Cache", name = "cached_node", remote = "node", store = "memory", ttl = "60s" }
```

**Migration:** Move each store from `remote.backends` to `remote.stores`. Use its former `name` as the table key to preserve the PostgreSQL namespace.
Remove the `name` and `type` fields from the store. Remove direct routes to the store.
If the new key differs from the old backend key, update every `Cache.store` reference to that store.
For example, `[remote.backends.mem]` with `name = "shared-memory"` becomes `[remote.stores.shared-memory]`.
In each affected `Cache`, change `store = "mem"` to `store = "shared-memory"`.

If the store used a token bucket, remove it. Choose a concurrency limit separately.
For older configurations, move `maxBytes` from `[cache]` to the `Memory` strategy. Then remove `[cache]`.
If you used the previous default, set `maxBytes = 67108864` (64 MiB). Add `store = "memory"` to each `Cache` that can share responses.
If two upstreams can give different answers to the same call, use separate stores.

The store name defines the namespace. The key includes the method, parameters, and query metadata.
The store uses the same key for `params: null` and an omitted `params` field. An empty array uses a different key.
All caches that reference the same store share entries. The cache that writes an entry sets its expiration time with `ttl`.
On a cache hit, `X-Lobster-Upstream` identifies the original endpoint if the server enables the header.
Each `Cache` still needs a unique `name` for metrics.
The `Memory` strategy can evict entries before their TTL expires to stay within `maxBytes`.
`Cache` skips errors, null results, and responses larger than `maxResponseBufferBytes`.
The cache removes the top-level `id` before storage. On a hit, it inserts the caller's `id` first without a JSON parse.
Nested `id` fields in `result` stay intact.

Each request reads the store independently. A batch looks up each distinct key once.
On a hit, `Cache` returns the stored response directly.
On a miss, identical HTTP calls within one `Cache` can share an in-flight upstream request.
WebSocket requests do not share in-flight calls.
The cache TTL must be zero or at least 1 ms.
With `ttl = "0s"`, `Cache` still requires `store` but skips all store reads and writes.

##### Store backpressure

The optional `backpressure.maxConcurrent` field limits concurrent operations per store in each process. The value must be a positive integer.
All caches that use the store share the limit. Each batch read uses one slot, regardless of the number of keys.
Each write uses one slot until it finishes. Without this field, only the limits of the strategy apply.

If all slots are busy, `Cache` sends the request upstream immediately and skips writes until a slot becomes available.
The client receives the upstream response. The store reports `outcome=skipped` and `reason=concurrency` in `lobster_store_operation_number`.

##### Shared PostgreSQL store

To share responses across instances, use the same table, `network`, and store name.
Use a different `network` for each chain.

Create the table and index before you enable the store. Grant the Lobster role `SELECT`, `INSERT`, `UPDATE`, and `DELETE` on the table.

```sql
CREATE UNLOGGED TABLE lobster_cache (
  key        TEXT PRIMARY KEY,
  value      BYTEA NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX ON lobster_cache (expires_at);
```

An unlogged table loses its contents after a database crash. Use a regular table if you need replication.

If your table has separate ID or upstream columns, create a new table with the schema shown above.
Set `table` to the new name on each upgraded instance. Keep the old table until all older instances stop.
The new cache starts empty.

For stored JSON bodies up to 1 MiB, `value` contains a binary header and the response without the top-level `id`.
The header records the format version, body size, Lobster version, Git SHA, and optional upstream name.
Cache format 2 has no ID offsets. Entries from format 1 count as cache misses.

For larger bodies, one SQL statement writes all pages atomically. The lookup row contains a generation ID, the header, and the first 1 MiB of JSON.
Each subsequent row uses `<generation>/<page number>` as its key. This lets a reader finish the same response after another writer replaces the lookup row.
Each reader fetches subsequent pages on demand. The store returns the connection to the pool after each query, before it sends the page.

Different builds can share entries with the same format version.
If Lobster cannot read the header or does not support the format version, it treats that entry as a cache miss.

Set `DATABASE_URI` to a PostgreSQL URI such as `postgresql://lobster@db.example.com:5432/lobster?sslmode=require`.
Set `store = "db"` on your `Cache`. See [the complete example](config/shared-cache.cue) for method routing.

```toml
[remote.stores.db]
backpressure = { maxConcurrent = 8 }

[remote.stores.db.strategy]
type = "Postgresql"
connectionUri = "${DATABASE_URI}"
network = "evm:1"
table = "lobster_cache"
maxConns = 8
readTimeout = "300ms"
writeTimeout = "2s"
```

Each store has its own pool of up to `maxConns` connections per instance. Lobster starts even if PostgreSQL is unavailable.
The `maxConcurrent` limit includes queued writes and operations that wait for a connection.
Each operation keeps its slot until the database call finishes or cancellation completes.
The store checks table access every five seconds. Until the check succeeds, `Cache` sends requests upstream.

- If the initial lookup exceeds `readTimeout`, `Cache` sends the calls upstream.
  Each subsequent page has its own `readTimeout`. If a page is missing or a read fails after output starts, Lobster interrupts the response.
  Each batch can return up to 16 MiB of encoded values, including headers.
  The first hit alone can exceed this limit, up to 64 MiB. Each JSON body must fit `maxResponseBufferBytes`.
- Writes run in the background. The queue and connection wait count toward `writeTimeout` and `ttl`.
  The store uses the database time from its last health check to calculate the expiration timestamp. Probe latency can shorten the TTL.
  Each store reserves up to 64 MiB for pending writes, including keys and encoded values. It skips writes that exceed this budget.
- Every five minutes, the store removes expired rows in batches of 10,000 for up to 30 seconds.
  Subsequent pages expire five minutes after the original TTL, even after a replacement. Cleanup can interrupt readers after this period.
  The table has no size limit. Monitor disk usage.

To compare whole values with 256 KiB and 1 MiB pages, run `sbt 'Test/runMain lobster.remotes.PostgresqlReadBenchmark'`.
The benchmark uses local PostgreSQL and measures the first chunk and total duration at the HTTP body encoder. It excludes network delivery.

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
- `lobster_remote_cache_hit_number{outcome="hit"|"coalesced"|"miss"}` counts each `Cache` lookup exactly once: `hit` (answered from the store), `coalesced` (shared an in-flight request), or `miss` (sent upstream). A `Cache` does not report to `lobster_remote_request_number`.
- `lobster_backpressure_rejected_number` counts calls that `Backpressure` rejected before any remote saw them.

#### Store metrics

`lobster_store_*` metrics identify the store by `remote.name` and `strategy` (`memory` or `postgresql`). PostgreSQL also adds `network`.
These metrics count operations that reach the storage strategy. The cache counter describes the calls that reach `Cache`.

| Metric | Type | Meaning |
|--------|------|---------|
| `lobster_store_operation_number` | counter | One `get` per distinct key in a batch or one `set` per finished write attempt |
| `lobster_store_operation_duration` | histogram | Seconds per operation, including queue and connection wait. Each key in a batch has the same duration. |
| `lobster_store_postgresql_pending_bytes` | gauge | Bytes reserved for queued and active writes, up to 64 MiB per store in each process |

The counter and histogram include `operation` (`get` or `set`) and `outcome`. Only the counter includes `method` and the optional `reason`:

- `get`: `hit` or `miss`. A miss means the strategy omitted the key (`not_returned`) or returned an invalid entry (`invalid`).
  PostgreSQL can omit keys when a batch reaches the read limit.
- `set`: `success` after the store accepts the entry. PostgreSQL reports success only after the SQL statement writes a row.
- `skipped`: all slots were busy (`concurrency`), the entry was `invalid` or `expired`, or the write exceeded `capacity`.
  PostgreSQL also skips operations if the store is `unhealthy`. It reports headers larger than 64 KiB as `invalid`.
- `error`: `timeout`, `sql`, or `other`. A canceled operation reports `canceled`.

For the store hit ratio, divide `get` hits by `get` hits plus misses.
Store operations do not contribute to `lobster_remote_request_number`.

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
