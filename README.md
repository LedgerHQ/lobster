<!--
SPDX-FileCopyrightText: 2025 Ledger SAS

SPDX-License-Identifier: Apache-2.0
-->

# 🦞 Lobster

**Lobster** is a high-performance, highly configurable JSON-RPC proxy server written in Scala 3. It provides intelligent routing, load balancing, health checking, failover mechanisms, and method rewriting for JSON-RPC requests, making it ideal for blockchain node management, API aggregation, and service reliability.

## 🌟 Key Features

- **🎯 Intelligent Routing**: Route requests based on JSON-RPC method names with flexible switching logic
- **⚖️ Load Balancing**: Weighted round-robin load balancing across multiple backend services
- **🔄 Failover Strategies**: Multiple failover mechanisms including basic fallback and JRPC-aware failover
- **📝 Method Rewriting**: Transform method names on-the-fly for API compatibility
- **🏥 Health Checking**: Configurable health checks with HTTP and JSON-RPC probes
- **📊 Observability**: OpenTelemetry metrics integration for monitoring and alerting
- **🐳 Container Ready**: Docker support with script-based configuration
- **🎨 Visual Configuration**: Generate Mermaid flowcharts of your proxy configuration
- **JSON-RPC Version Compatibility**: translate from jsonrpc 2.0 to 1.0 for legacy endpoints 
- **⚡ High Performance**: Built on Cats Effect 3, fs2-data-json and HTTP4s

## 🏗️ Architecture

Lobster uses a composable architecture where you build proxy configurations by combining different remote types. 

### Remote Types

| Type             | Description                                    | Use Case                       |
| ---------------- | ---------------------------------------------- | ------------------------------ |
| **Endpoint**     | Single backend service                         | Basic proxy target             |
| **LoadBalancer** | Weighted round-robin across multiple endpoints | High availability, performance |
| **Fallback**     | Primary/secondary with health-based switching  | Simple failover                |
| **Failover**     | Retry on specific JSON-RPC response conditions | Error recovery                 |
| **Switch**       | Route by method name                           | API aggregation                |
| **Rewrite**      | Transform method names                         | API compatibility              |
| **Cache**        | TTL-bounded response cache (Caffeine-backed)   | Cut upstream cost / latency    |
| **Backpressure** | Rate-limit a guarded remote with a pluggable strategy (Token Bucket) | Respect a provider's quota |
| **Deny**         | Answer every method with `-32601 Method not found` | Allow only the branches of a Switch |
| **MethodFilter** | Allow only, or deny, the methods that match regex patterns (`-32601` otherwise) | Block `debug_.*`, or expose only `eth_.*` |

## 🚀 Quick Start

### Standalone with TOML Configuration (Recommended)

1. **Build the application:**
   ```bash
   sbt assembly
   ```

2. **Create a configuration file** (e.g., `proxy.toml`):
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
   node1 = { type = "Endpoint", name = "node1", uri = "http://node1:8545" }
   node2 = { type = "Endpoint", name = "node2", uri = "http://node2:8545" }

   [remote.backends.lb]
   type = "LoadBalancer"
   remotes = [
     { remote = "node1", weight = 1 },
     { remote = "node2", weight = 1 }
   ]

   # Frontend entrypoints
   [remote.frontends]
   "/" = { path = "/", remote = "lb" }
   ```

3. **Run the proxy:**
   ```bash
   java -jar target/lobster-uber.jar proxy.toml
   ```

## JSON-RPC Version Compatibility

Lobster is designed to work seamlessly with different JSON-RPC versions:

- **Client Interface**: Accepts only **JSON-RPC 2.0** requests from clients
- **Backend Support**: Can proxy to backends using either **JSON-RPC 1.0** or **JSON-RPC 2.0**
- **Automatic Translation**: When configured with `version: Version.V1`, Lobster automatically adds the required `"jsonrpc": "2.0"` field to responses from JSON-RPC 1.0 backends

This allows you to modernize your infrastructure gradually while maintaining compatibility with legacy JSON-RPC 1.0 services.

## 📝 TOML Configuration Examples

For production deployments, TOML configuration provides a declarative approach to define your proxy setup. See the `docs/topology-examples/` folder for complete configuration files:

### Simple Load Balancer (`docs/topology-examples/load-balancer.toml`)
Load balance requests across multiple nodes with equal weights.

### Method-Based Routing (`docs/topology-examples/method-routing.toml`) 
Route specific JSON-RPC methods to different backend services (e.g., archive node for historical queries).

### Complex Configuration with Health Checks (`docs/topology-examples/health-checks.toml`)
Advanced setup with periodic health checks and fallback mechanisms.

### Production Examples

- **Bitcoin Node Load Balancer**: `docs/topology-examples/bitcoin-nodes.toml`
- **MEV Protection Proxy**: `docs/topology-examples/mev-protection.toml` 
- **Solana Archive Router**: `docs/topology-examples/solana-routing.toml`

## 🔧 Built-in Configurations

Lobster comes with several pre-built configurations available in both TOML and Scala script formats:

### Bitcoin Node Load Balancer

**TOML Configuration**: See `docs/topology-examples/bitcoin-nodes.toml`

**Scala Script (`node-proxy.sc`):**
```bash
# Environment variables
export NODES_LIST="node1,node2,node3"
export REGULAR_NODE_PORT="8332"
export NODE_AUTH="user:password"

# Run
docker run --network=host \
  -e NODES_LIST -e REGULAR_NODE_PORT -e NODE_AUTH \
  -v $(pwd)/bin/node-proxy.sc:/app/proxy.sc \
  lobster /app/proxy.sc
```

### MEV Protection Proxy

**TOML Configuration**: See `docs/topology-examples/mev-protection.toml`

**Scala Script (`mev-proxy.sc`):**
```bash
# Environment variables
export REGULAR_NODE_HOST="localhost"
export REGULAR_NODE_PORT="8545"
export MEV_BLINK_NODE_URI="http://mev-blink:8545"
export MEV_MERKLE_NODE_URI="http://mev-merkle:8545"
export MEV_MERKLE_NODE_PATH="/v1/jsonrpc"

# Run
docker run --network=host \
  -e REGULAR_NODE_HOST -e REGULAR_NODE_PORT \
  -e MEV_BLINK_NODE_URI -e MEV_MERKLE_NODE_URI -e MEV_MERKLE_NODE_PATH \
  -v $(pwd)/bin/mev-proxy.sc:/app/proxy.sc \
  lobster /app/proxy.sc
```

### Solana Archive Node Router

**TOML Configuration**: See `docs/topology-examples/solana-routing.toml`

## 🚀 Production Deployment

### Standalone Application

1. **Build the application:**
   ```bash
   sbt assembly
   ```

2. **Create your configuration file:**
   ```bash
   # Use one of the provided examples as a starting point
   cp docs/topology-examples/load-balancer.toml config.toml
   
   # Or create your own configuration
   cat > config.toml << 'EOF'
   host = "0.0.0.0"
   port = 8082
   log = "INFO"
   telemetry = "Yes"

   [remote.backends]
   backend = { type = "Endpoint", name = "backend", uri = "http://backend:8545" }

   [remote.frontends]
   "/" = { path = "/", remote = "backend" }
   EOF
   ```

3. **Run the proxy:**
   ```bash
   java -jar target/lobster-uber.jar config.toml
   
   # Or use one of the provided examples:
   java -jar target/lobster-uber.jar docs/topology-examples/load-balancer.toml
   ```

### Docker Deployment

1. **Create a Dockerfile:**
   ```dockerfile
   FROM openjdk:21-jre-slim
   COPY target/lobster-uber.jar /app/lobster.jar
   COPY docs/topology-examples/load-balancer.toml /app/config.toml
   EXPOSE 8082 18082
   CMD ["java", "-jar", "/app/lobster.jar", "/app/config.toml"]
   ```

2. **Build and run:**
   ```bash
   docker build -t my-lobster-proxy .
   docker run -p 8082:8082 -p 18082:18082 my-lobster-proxy
   ```

### Environment-based Configuration

You can use environment variables in your TOML configuration by processing them before starting Lobster:

```bash
# Use envsubst to substitute environment variables
envsubst < docs/topology-examples/config.template.toml > config.toml
java -jar target/lobster-uber.jar config.toml
```

Or create a custom template - example `config.template.toml`:
```toml
host = "0.0.0.0"
port = 8082
log = "${LOG_LEVEL:-INFO}"

[remote.backends]
backend = { type = "Endpoint", name = "backend", uri = "${BACKEND_URI}" }

[remote.frontends]
"/" = { path = "/", remote = "backend" }
```

## 🌐 API Reference

### HTTP Endpoints

| Endpoint                | Method | Description                                        |
| ----------------------- | ------ | -------------------------------------------------- |
| `/`                     | POST   | Main JSON-RPC proxy endpoint                       |
| `/admin/probes/health`  | GET    | Health check (returns 200 if all backends healthy) |
| `/admin/probes/healthz` | GET    | Liveness probe (always returns 200)                |

### TOML Configuration Reference

#### Server Configuration

```toml
host = "0.0.0.0"        # Main server host (default: 0.0.0.0)
port = 8082             # Main server port (default: 8082)
adminHost = "0.0.0.0"   # Admin server host (default: 0.0.0.0)
adminPort = 18082       # Admin server port (default: 18082)
log = "INFO"            # Log level: TRACE, DEBUG, INFO, WARN, ERROR (default: INFO)
telemetry = "Yes"       # Enable telemetry: Yes, No (default: Yes)
```

#### Remote Configuration Structure

```toml
[remote.backends]
# Define reusable backend remotes
my_endpoint = { type = "Endpoint", name = "backend", uri = "http://backend:8545" }

[remote.backends.lb]
# Complex remotes can also be defined as sub-tables
type = "LoadBalancer"
remotes = [
  { remote = "my_endpoint", weight = 1 }
]

[remote.frontends]
# Map URL paths to backend remotes
"/" = { path = "/", remote = "lb" }
```

#### Frontend Configuration

Each entry in `[remote.frontends]` has the following fields:

| Field | Type | Default | Description |
| ----- | ---- | ------- | ----------- |
| `path` | string | *(required)* | URL path this frontend listens on |
| `remote` | RemoteDesc | *(required)* | Backend remote to proxy to |
| `logRpcError` | table | *(absent)* | When present, its `method` field is a regex matched against the RPC method name. When a backend response carries a JSON-RPC `error` field and the method matches, a structured **WARN** log is emitted (see [RPC error logging](#rpc-error-logging)). Multiple methods can be OR'd: `"^eth_call$\|^eth_sendRawTransaction$"`. |

#### Remote Types

- **Endpoint**: `{ type = "Endpoint", name = "...", uri = "...", [path = "..."], [authToken = "..."], [version = "V1"|"V2"], [healthDesc = {...}] }`
- **LoadBalancer**: `{ type = "LoadBalancer", remotes = [{ remote = "...", weight = N }] }`
- **Switch**: `{ type = "Switch", remotes = [{ name = "method", remote = "..." }], default = "..." }`
- **FallBack**: `{ type = "FallBack", primary = "...", fallback = "..." }`
- **JrpcFailover**: `{ type = "JrpcFailover", primary = "...", fallback = "...", [healthMode = "All"|"Any"], [nonFailoverErrorCodes = [...]] }` — JSON-RPC error responses are replayed on `fallback`, except those whose `error.code` is in `nonFailoverErrorCodes` (returned as-is; empty by default, so every error fails over)
- **Rewrite**: `{ type = "Rewrite", remote = "...", mapping = { "old_method" = "new_method" } }`
- **Cache**: `{ type = "Cache", remote = "...", ttl = "60s" }`
- **Backpressure**: `{ type = "Backpressure", remote = "...", strategy = { type = "TokenBucket", capacity = N, refresh = { interval = "...", [time = "HH:MM:SS"], [zone = "..."] } } }`
- **Deny**: `{ type = "Deny" }` — as the `default` of a Switch, only the switch branches are allowed
- **MethodFilter**: `{ type = "MethodFilter", mode = "Allow"|"Deny", methods = ["eth_.*", "net_version"], remote = "..." }` — a pattern is a regex that matches the whole method name
- **Ref**: `{ type = "Ref", name = "reference_name" }` or just `"reference_name"`

#### RPC Error Logging

When `logRpcError` is configured on a frontend, Lobster emits a `WARN` log for every JSON-RPC response that carries an `error` field and whose request method matches the `method` regex. This is designed to feed Datadog widgets aggregating error categories.

The emitted log entry includes these flat fields (suitable as Datadog facets):

| Field | Value |
| ----- | ----- |
| `message` | `"RPC error from node"` |
| `rpc.method` | JSON-RPC method name (e.g. `"eth_sendRawTransaction"`) |
| `rpc.id` | Stringified request ID |
| `error.kind` | JSON-RPC `error.code` (e.g. `-32000`) |
| `error.message` | JSON-RPC `error.message` string |
| `fingerprint` | Request fingerprint for correlation |
| `uri` | Frontend URI |

Example TOML configuration:

```toml
[remote.frontends]
"/eth" = {
  path = "/eth",
  remote = "mainnet",
  logRpcError = { method = "^eth_sendRawTransaction$|^eth_call$" }
}
```

#### Response Cache

A single Caffeine-backed cache is shared by every `Cache` remote in the topology. The cache is
always built (default budget: **64 MiB**); override it with a top-level `[cache]` block:

```toml
[cache]
maxBytes = 1073741824  # global byte budget for cached responses (default: 64 MiB)
```

Each `Cache` remote sets its own TTL via the `ttl` field. The cache key is `(method, params)`,
namespaced per `Cache` node, so the same backend can sit behind multiple `Cache` remotes with
different TTLs without entry collisions. Errored responses (`error` set, or `result` null/missing)
are never cached.

#### Backpressure

A `Backpressure` remote guards a single inner remote with a **pluggable admission strategy**.
Each incoming request debits one token per JSON-RPC call, **all-or-nothing** (a batch of N calls
needs N tokens; if fewer remain the whole batch is rejected). When the strategy admits, the
request is forwarded to the guarded remote. When it refuses, Lobster replies
**`429 Too Many Requests`** with a JSON-RPC error body (`code -32005`,
`"Backpressure: rate limit exhausted"`) — it does **not** forward upstream. The 429 also carries
the standard rate-limit headers:

| Header | Meaning |
| ------ | ------- |
| `Retry-After` | Seconds until the quota refills |
| `X-RateLimit-Limit` | Total quota for the window (bucket `capacity`) |
| `X-RateLimit-Remaining` | Tokens still available in the current window |
| `X-RateLimit-Reset` | UNIX timestamp (seconds) when the quota next refills |

The baseline strategy is **`TokenBucket`**: a shared token count, reset to `capacity` by a
background fiber on a recurring schedule. The strategy is pluggable (`type` discriminator), so
new algorithms can be added without changing the node.

```toml
[remote.backends.guarded]
type   = "Backpressure"
remote = "paid_node"

[remote.backends.guarded.strategy]
type     = "TokenBucket"
capacity = 100000          # tokens per refill window

[remote.backends.guarded.strategy.refresh]
interval = "24h"           # refill spacing — must be <= 1 day
time     = "00:00:00"      # optional wall-clock anchor (default: phased to process start)
zone     = "Europe/Paris"  # optional named zone for `time` (default: UTC)
```

**Refill schedule — modulo phase-aligned grid.** The bucket refills on a wall-clock grid spaced
`interval` apart. `time` (interpreted in `zone`) sets the grid's **phase**: the global offset of
the whole grid. Only `time mod interval` is significant, and the first refill is always at most
one interval away — there is never a long dead period. When `time` is omitted the grid is phased
to process startup. `interval` is validated to be **≤ 1 day** (rejected at parse time otherwise),
which keeps the anchor unambiguous.

| `interval` | `time`   | refills at                          | first refill        |
| ---------- | -------- | ----------------------------------- | ------------------- |
| `24h`      | `00:00`  | once daily at midnight              | next midnight (≤24h)|
| `1h`       | `00:30`  | `:30` past every hour               | next `:30` (≤1h)    |
| `5m`       | `00:00`  | clock 5-min marks (`:00,:05,:10…`)  | next mark (≤5m)     |
| `5m`       | `00:02`  | phase-shifted (`:02,:07,:12…`)      | next mark (≤5m)     |
| `5m`       | *absent* | every 5m from process start         | startup + 5m        |

Because only `time mod interval` matters, `00:00` and `00:05` describe the **same** schedule for a
5-minute interval. This is what lets you sync the refill marks to a provider that resets its quota
on clock boundaries (e.g. daily at midnight in a given timezone) rather than at whatever moment
your process happened to start.

> **Tip:** place a `Cache` **outside** a `Backpressure` (`Cache → Backpressure → Endpoint`) so
> cache hits are served before tokens are spent, and only true upstream misses consume the quota.

## ✅ Config Validation

The `toml-verif` tool validates Lobster TOML configuration files without starting the server. Config files live in `toml-verif/deposit/`.

```bash
# Validate all .toml files in toml-verif/deposit/
sbt "tomlVerif/run"

# Validate a single file in toml-verif/deposit/
sbt "tomlVerif/run example.toml"
```

Environment variables referenced in the config (e.g. `${NODE_PORT}`) are automatically substituted with a placeholder so structural validation always runs without needing a real environment set up.

If a file is malformed, `[FAIL]` is printed with the parse error location and the process exits with a non-zero code.

## 📊 Monitoring & Observability

Lobster provides comprehensive OpenTelemetry metrics:

### Metrics

Every instrument below carries a `remote.name` attribute. The `Instrumented` node adds a `layer`
attribute (`frontend` or `backend`).

| Metric | Type | Extra attributes | Meaning |
|--------|------|------------------|---------|
| `lobster_remote_health` | gauge | — | Health of the remote (0 or 1) |
| `lobster_remote_batch_number` | counter | `status`, `error.class` | Network round trips |
| `lobster_remote_batch_duration` | histogram | — | Round trip time in milliseconds |
| `lobster_remote_request_number` | counter | `method`, `success` | JSON-RPC calls a remote answered |
| `lobster_incoming_request_number` | counter | `user_agent.name` | HTTP requests received before routing |
| `lobster_incoming_batch_rejected_number` | counter | `method`, `user_agent.name` | JSON-RPC calls in batches over `maxIncomingBatchSize` |
| `lobster_remote_response_bytes_total` | counter | `method` | Bytes of the JSON-RPC responses, `frontend` layer only |
| `lobster_remote_cache_hit_number` | counter | `method`, `hit` | `Cache` lookups, split by hit and miss |
| `lobster_cache_evictions` | gauge | — | Entries evicted from a `Cache` since start |
| `lobster_cache_eviction_weight` | gauge | — | Bytes evicted from a `Cache` since start |
| `lobster_backpressure_tokens_available` | gauge | — | Tokens left in a `Backpressure` bucket |
| `lobster_backpressure_rejected_number` | counter | `method` | JSON-RPC calls rejected by `Backpressure` |
| `lobster_remote_http_ttfb` | histogram | — | Time to first byte from the remote |
| `lobster_remote_http_pool_connections` | gauge | — | Connections in the HTTP pool |
| `lobster_remote_http_inflight` | gauge | — | Connections checked out of the pool |

Each metric counts one thing only, so per-method traffic is a sum of disjoint parts:

- `lobster_remote_request_number` counts the calls a remote answered.
- `lobster_remote_cache_hit_number{hit="true"}` counts the calls a `Cache` answered. A `Cache` never
  reports to `lobster_remote_request_number`.
- `lobster_backpressure_rejected_number` counts the calls `Backpressure` dropped before any remote
  saw them.

Add the three to get the true inbound count per method.

### Caller identification

Lobster reads the `User-Agent` header on each frontend request (HTTP and WebSocket upgrade). It has
no built-in list of clients: the `userAgents` list of the config names them. Lobster tests the list
in order, and the first match gives the name. Put the specific patterns before the generic ones. An
unlisted client gives `other`, and a missing header gives `unknown`. Without `userAgents`, each
client with a header gives `other`.

A `pattern` is a regex searched in the raw header: anchor it with `^`, and use `(?i)` to ignore case.
A `name` uses lowercase letters, digits, `.`, `_` or `-`, and cannot be `unknown` or `other`. Lobster
validates both when it loads the config. At `DEBUG` level, Lobster logs the raw header of each
`other` client, to help complete the list.

```toml
userAgents = [
  { name = "node-fetch", pattern = "^node-fetch/" },
  { name = "node",       pattern = "^node" },          # after node-fetch, or it hides it
  { name = "browser",    pattern = "^Mozilla/" },
]
```

The names come from the config, never from a request, so the attribute stays bounded.

The client name is the `user_agent.name` field on the request logs, and the `user_agent.name`
attribute on `lobster_incoming_request_number` and `lobster_incoming_batch_rejected_number`. It is
not on `lobster_remote_request_number`, because it would multiply the `method` series of each remote.
Lobster does not keep the raw `User-Agent`.
