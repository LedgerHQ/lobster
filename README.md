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

| Type | Description | Use Case |
|------|-------------|----------|
| **Endpoint** | Single backend service | Basic proxy target |
| **LoadBalancer** | Weighted round-robin across multiple endpoints | High availability, performance |
| **Fallback** | Primary/secondary with health-based switching | Simple failover |
| **Failover** | Retry on specific JSON-RPC response conditions | Error recovery |
| **Switch** | Route by method name | API aggregation |
| **Rewrite** | Transform method names | API compatibility |

## 🚀 Quick Start

### Using Docker (Recommended)

1. **Build the Docker image:**
   ```bash
   docker build -f Dockerfile-script-runner -t lobster .
   ```

2. **Create a proxy script** (e.g., `my-proxy.sc`) - see [SCRIPTING.md](SCRIPTING.md) for detailed examples:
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

For comprehensive scripting documentation and configuration examples, see **[SCRIPTING.md](SCRIPTING.md)**.

## JSON-RPC Version Compatibility

Lobster is designed to work seamlessly with different JSON-RPC versions:

- **Client Interface**: Accepts only **JSON-RPC 2.0** requests from clients
- **Backend Support**: Can proxy to backends using either **JSON-RPC 1.0** or **JSON-RPC 2.0**
- **Automatic Translation**: When configured with `version: Version.V1`, Lobster automatically adds the required `"jsonrpc": "2.0"` field to responses from JSON-RPC 1.0 backends

This allows you to modernize your infrastructure gradually while maintaining compatibility with legacy JSON-RPC 1.0 services. See [SCRIPTING.md](SCRIPTING.md) for configuration examples.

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

For detailed DSL documentation and examples, see **[SCRIPTING.md](SCRIPTING.md)**.

## 📊 Monitoring & Observability

Lobster provides comprehensive OpenTelemetry metrics:

### Metrics

- `lobster.remote.{name}.health`: Health status of each remote (0/1)
- `lobster.remote.{name}.batch.number`: Number of request batches
- `lobster.remote.{name}.batch.duration`: Batch processing time histogram
- `lobster.remote.{name}.request.number`: Total number of requests
