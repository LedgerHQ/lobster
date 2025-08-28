# 🦞 Lobster Scripting Guide

This guide covers how to use Lobster's Scala scripting DSL to configure proxy setups.

## 🏗️ Architecture Overview

Lobster uses a composable architecture where you build proxy configurations by combining different remote types:

```scala
// Example: MEV protection proxy

val regularNode = ???
val partnerNode = ???

val mevNode = partnerBackend
    .rewrite("ledger_sendMevProtectedTransaction" -> "eth_sendRawTransaction")
    .fallback(regularNode)

val mevProxy = switch(default = regularNode)(
  "ledger_sendMevProtectedTransaction" -> mevNode 
)
```

### Remote Types

| Type | Description | Use Case |
|------|-------------|----------|
| **Endpoint** | Single backend service | Basic proxy target |
| **LoadBalancer** | Weighted round-robin across multiple endpoints | High availability, performance |
| **Fallback** | Primary/secondary with health-based switching | Simple failover |
| **JrpcFailover** | Retry on specific JSON-RPC response conditions | Error recovery |
| **Switch** | Route by method name | API aggregation |
| **Rewrite** | Transform method names | API compatibility |

## 🚀 Quick Start with Scripts

### Using Docker (Recommended)

1. **Build the Docker image:**
   ```bash
   docker build -f Dockerfile-script-runner -t lobster .
   ```

2. **Create a proxy script** (e.g., `my-proxy.sc`):
   ```scala
   //> using jar "../target/lobster-uber.jar"
   import lobster.scripting.dsl.*
   
   val backend = endpoint("my-service", "http://backend:8080")
   startProxy(backend)
   ```

3. **Run with Docker:**
   ```bash
   docker run --network=host \
     -v $(pwd)/my-proxy.sc:/app/proxy.sc \
     lobster /app/proxy.sc
   ```

### Building from Source

```bash
# Build the uber JAR
sbt assembly

# Run a script directly
scala-cli run --extra-jar target/lobster-uber.jar bin/node-proxy.sc
```

## 📝 Configuration Examples

### 1. Simple Load Balancer

```scala
import lobster.scripting.dsl.*

val nodes = List("node1", "node2", "node3").map { name =>
  endpoint(name, s"http://$name:8545")
}

val proxy = balance(nodes.map(_ -> 1)*)
startProxy(proxy)
```

### 2. Method-Based Routing

```scala
import lobster.scripting.dsl.*

val regularNode = endpoint("regular", "http://regular-node:8545")
val archiveNode = endpoint("archive", "http://archive-node:8545") 

val proxy = switch(default = regularNode)(
  "eth_getLogs" -> archiveNode,
  "eth_getBlockByNumber" -> archiveNode,
  "debug_traceTransaction" -> archiveNode
)

startProxy(proxy)
```

### 3. MEV Protection with Failover

```scala
import lobster.scripting.dsl.*

val regularNode = endpoint("regular", "http://regular:8545")
val mevNode = endpoint("mev", "http://mev-protection:8545")
  .rewrite("ledger_sendMevProtectedTransaction" -> "eth_sendRawTransaction")
  .fallback(regularNode)

val proxy = switch(default = regularNode)(
  "ledger_sendMevProtectedTransaction" -> mevNode
)

startProxy(proxy)
```

### 4. Health Checks and Monitoring

```scala
import lobster.scripting.dsl.*
import concurrent.duration.*

val backend = endpoint(
  "monitored-service", 
  "http://backend:8545",
  healthCheck = Checks.jrpc(
    WireRequest(RequestID.Txt("health"), "eth_chainId", None)
  ).every(30.seconds)
)

startProxy(backend)
```

### 5. JSON-RPC Version Compatibility

```scala
import lobster.scripting.dsl.*

// JSON-RPC 2.0 backend (default)
val modernNode = endpoint("modern", "http://modern-node:8545")

// JSON-RPC 1.0 backend (legacy)
val legacyNode = endpoint(
  "legacy", 
  "http://legacy-node:8545", 
  version = Version.V1  // Automatically handles version translation
)

val proxy = balance((modernNode, 1), (legacyNode, 1))
startProxy(proxy)
```

## 🔧 Built-in Proxy Scripts

Lobster comes with several pre-built proxy configurations:

### Bitcoin Node Load Balancer (`node-proxy.sc`)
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

### MEV Protection Proxy (`mev-proxy.sc`)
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

### Solana Archive Node Router (`solana-proxy.sc`)
```bash
# Environment variables
export REGULAR_NODE_HOST="localhost"
export REGULAR_NODE_PORT="8899"
export ARCHIVE_NODE_URI="http://archive:8899"

# Run
docker run --network=host \
  -e REGULAR_NODE_HOST -e REGULAR_NODE_PORT -e ARCHIVE_NODE_URI \
  -v $(pwd)/bin/solana-proxy.sc:/app/proxy.sc \
  lobster /app/proxy.sc
```

## 🌐 Configuration DSL Reference

### `endpoint()` Function

```scala
def endpoint(
  name: String,                              // Unique identifier for this endpoint
  uri: String,                               // Base URI of the backend service
  path: String = "",                         // Optional path to append to URI
  authToken: String = "",                    // Optional HTTP Basic Auth token
  healthCheck: HealthCheckDesc = Checks.enabled,  // Health check configuration
  version: Version = Version.V2              // JSON-RPC version (V1 or V2)
): RemoteDesc
```

**Parameters:**
- `version`: Set to `Version.V1` for legacy JSON-RPC 1.0 backends, `Version.V2` (default) for modern backends
- `authToken`: Format as `"username:password"` for HTTP Basic Authentication
- `healthCheck`: Use `Checks.http()`, `Checks.jrpc()`, `Checks.enabled`, or `Checks.disabled`

### Health Check Configuration

```scala
// Basic HTTP health check
healthCheck = Checks.http().every(30.seconds)

// JSON-RPC method-based health check
healthCheck = Checks.jrpc(
  WireRequest(RequestID.Txt("health"), "eth_chainId", None)
).every(30.seconds)

// Disable health checks
healthCheck = Checks.disabled

// Use default health check
healthCheck = Checks.enabled
```

### Load Balancing

```scala
// Simple equal-weight balance
val proxy = balance(node1, node2, node3)

// Weighted balance
val proxy = balance(
  (node1, 3),  // 3x weight
  (node2, 2),  // 2x weight
  (node3, 1)   // 1x weight
)
```

### Method Switching

```scala
val proxy = switch(default = regularNode)(
  "eth_getLogs" -> archiveNode,
  "debug_traceTransaction" -> archiveNode,
  "ledger_sendMevProtectedTransaction" -> mevNode
)
```

### Method Rewriting

```scala
val rewrittenNode = endpoint("api", "http://api:8545")
  .rewrite(
    "ledger_sendMevProtectedTransaction" -> "eth_sendRawTransaction",
    "custom_getBalance" -> "eth_getBalance"
  )
```

### Failover Strategies

```scala
// Simple failover (health-based)
val withFailover = primaryNode.fallback(backupNode)

// JSON-RPC aware failover (retry on specific errors)
val jrpcFailover = primaryNode.jrpcFailover(backupNode)
```

### Starting the Proxy

```scala
// Start with default configuration
startProxy(proxyConfig)

// Start with custom host/port
startProxy(proxyConfig, host = "0.0.0.0", port = 8080)
```

## 🎨 Visual Configuration

Generate Mermaid flowcharts of your proxy configuration:

```scala
import lobster.mermaid.Flowchart

val config = switch(default = regularNode)(
  "special_method" -> specialNode.fallback(regularNode)
)

println(Flowchart(config))
```

Output:
```mermaid
flowchart LR
id1[Method Switch 🔀]
id2[🌏 special-node]
id3[Fallback 🪂]
id4[🌏 regular-node]
id1 --special_method()--> id3
id3 --Primary ✅--> id2
id3 --Fallback ⚠--> id4
id1 --Default()--> id4
```

## 📝 Script File Structure

A typical Lobster script follows this structure:

```scala
//> using jar "../target/lobster-uber.jar"
import lobster.scripting.dsl.*
import concurrent.duration.*

// Define your endpoints
val node1 = endpoint("node1", "http://node1:8545")
val node2 = endpoint("node2", "http://node2:8545")

// Compose your proxy configuration
val proxy = balance((node1, 1), (node2, 1))

// Start the proxy
startProxy(proxy)
```

### Environment Variables in Scripts

Scripts can access environment variables using standard Scala:

```scala
import sys.env

val nodeHost = env.getOrElse("NODE_HOST", "localhost")
val nodePort = env.getOrElse("NODE_PORT", "8545")
val authToken = env.get("AUTH_TOKEN")

val node = endpoint(
  "main-node",
  s"http://$nodeHost:$nodePort",
  authToken = authToken.getOrElse("")
)
```

## 🔍 Advanced Examples

### Complex Multi-Chain Router

```scala
import lobster.scripting.dsl.*

// Ethereum nodes
val ethRegular = endpoint("eth-regular", "http://eth-regular:8545")
val ethArchive = endpoint("eth-archive", "http://eth-archive:8545")

// Bitcoin nodes  
val btcNodes = List("btc1", "btc2", "btc3").map { name =>
  endpoint(name, s"http://$name:8332", authToken = "user:pass")
}

// Solana nodes
val solRegular = endpoint("sol-regular", "http://sol-regular:8899")
val solArchive = endpoint("sol-archive", "http://sol-archive:8899")

// Ethereum routing (archive for heavy queries)
val ethProxy = switch(default = ethRegular)(
  "eth_getLogs" -> ethArchive,
  "debug_traceTransaction" -> ethArchive
)

// Bitcoin load balancer
val btcProxy = balance(btcNodes.map(_ -> 1)*)

// Solana routing
val solProxy = switch(default = solRegular)(
  "getAccountInfo" -> solArchive,
  "getProgramAccounts" -> solArchive
)

// Main router based on method prefixes
val mainProxy = switch(default = ethProxy)(
  "getblock" -> btcProxy,          // Bitcoin methods
  "getbalance" -> btcProxy,
  "sendrawtransaction" -> btcProxy,
  "getAccountInfo" -> solProxy,     // Solana methods
  "getSlot" -> solProxy,
  "sendTransaction" -> solProxy
)

startProxy(mainProxy)
```

### MEV Protection with Multiple Providers

```scala
import lobster.scripting.dsl.*

val regularNode = endpoint("regular", "http://regular:8545")

// Multiple MEV protection providers
val blinkNode = endpoint("blink", "http://blink:8545")
  .rewrite("ledger_sendMevProtectedTransaction" -> "eth_sendRawTransaction")

val merkleNode = endpoint("merkle", "http://merkle:8545", path = "/v1/jsonrpc")
  .rewrite("ledger_sendMevProtectedTransaction" -> "eth_sendRawTransaction")

// Load balance between MEV providers with fallback to regular node
val mevBalance = balance((blinkNode, 1), (merkleNode, 1))
  .fallback(regularNode)

val proxy = switch(default = regularNode)(
  "ledger_sendMevProtectedTransaction" -> mevBalance
)

startProxy(proxy)
```
