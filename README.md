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

## 🚀 Quick Start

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

## JSON-RPC Version Compatibility

Lobster is designed to work seamlessly with different JSON-RPC versions:

- **Client Interface**: Accepts only **JSON-RPC 2.0** requests from clients
- **Backend Support**: Can proxy to backends using either **JSON-RPC 1.0** or **JSON-RPC 2.0**
- **Automatic Translation**: When configured with `version: Version.V1`, Lobster automatically adds the required `"jsonrpc": "2.0"` field to responses from JSON-RPC 1.0 backends

### Example: Mixing JSON-RPC Versions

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

This allows you to modernize your infrastructure gradually while maintaining compatibility with legacy JSON-RPC 1.0 services.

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

## 🌐 API Reference

### HTTP Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | POST | Main JSON-RPC proxy endpoint |
| `/admin/probes/health` | GET | Health check (returns 200 if all backends healthy) |
| `/admin/probes/healthz` | GET | Liveness probe (always returns 200) |

### Configuration DSL

#### `endpoint()` Function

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

### Response Headers

- **X-Backend-Server**: Lists which backend servers handled the request

### Configuration Ports

- **Main Server**: `8082` (configurable)
- **Admin Server**: `18082` (configurable)

## 📊 Monitoring & Observability

Lobster provides comprehensive OpenTelemetry metrics:

### Metrics

- `lobster.remote.{name}.health`: Health status of each remote (0/1)
- `lobster.remote.{name}.batch.number`: Number of request batches
- `lobster.remote.{name}.batch.duration`: Batch processing time histogram
- `lobster.remote.{name}.request.number`: Total number of requests

### Configuration

Set environment variables for OpenTelemetry:
```bash
export OTEL_EXPORTER_OTLP_ENDPOINT="http://jaeger:4317"
export OTEL_SERVICE_NAME="lobster-proxy"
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

## 🛠️ Development

### Prerequisites

- Java 21+
- Scala 3.7.1
- sbt 1.11.2

### Building

```bash
# Compile
sbt compile

# Run tests
sbt test

# Build assembly
sbt assembly

# Format code
sbt scalafmt
```

### Testing

```bash
# Run all tests
sbt test

# Run specific test suite
sbt "testOnly *LoadBalancerTest"

# Run integration tests
sbt "testOnly *ProxyIntegrationTest"
```

### Project Structure

```
src/
├── main/scala/lobster/
│   ├── Lobster.scala              # Main application entry point
│   ├── LobsterServer.scala        # HTTP server implementation
│   ├── Remote.scala               # Core Remote trait
│   ├── Interpreter.scala          # Configuration interpreter
│   ├── package.scala              # Core types and data structures
│   ├── remotes/                   # Remote implementations
│   │   ├── HttpRemote.scala       # HTTP backend client
│   │   ├── LoadBalancer.scala     # Load balancing logic
│   │   ├── Fallback.scala         # Simple failover
│   │   ├── JrpcFailover.scala     # JSON-RPC aware failover
│   │   ├── Switch.scala           # Method-based routing
│   │   └── Rewrite.scala          # Method name transformation
│   ├── scripting/dsl.scala        # Script DSL
│   └── mermaid/Flowchart.scala    # Visualization
├── test/scala/lobster/            # Test suites
└── main/resources/                # Configuration resources
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/amazing-feature`
3. Make your changes and add tests
4. Run the test suite: `sbt test`
5. Format your code: `sbt scalafmt`
6. Commit your changes (with conventional commit): `git commit -m 'feat: add amazing feature'`
7. Push to the branch: `git push origin feature/amazing-feature`
8. Open a Pull Request
