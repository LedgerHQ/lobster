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

Lobster can be used in two ways: **Standalone with TOML configuration** (recommended for production) or **Scala scripting** (recommended for prototyping and development).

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

   # Remote configuration
   [remote.refs]
   node1 = { type = "Endpoint", name = "node1", uri = "http://node1:8545" }
   node2 = { type = "Endpoint", name = "node2", uri = "http://node2:8545" }

   [remote.root]
   type = "LoadBalancer"
   remotes = [
     { remote = "node1", weight = 1 },
     { remote = "node2", weight = 1 }
   ]
   ```

3. **Run the proxy:**
   ```bash
   java -jar target/lobster-uber.jar proxy.toml
   ```

### Scala Scripting (Development & Prototyping)

For development and rapid prototyping, you can use Scala scripts - see [SCRIPTING.md](SCRIPTING.md) for detailed examples:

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

For comprehensive TOML configuration examples and scripting documentation, see **[SCRIPTING.md](SCRIPTING.md)**.

## JSON-RPC Version Compatibility

Lobster is designed to work seamlessly with different JSON-RPC versions:

- **Client Interface**: Accepts only **JSON-RPC 2.0** requests from clients
- **Backend Support**: Can proxy to backends using either **JSON-RPC 1.0** or **JSON-RPC 2.0**
- **Automatic Translation**: When configured with `version: Version.V1`, Lobster automatically adds the required `"jsonrpc": "2.0"` field to responses from JSON-RPC 1.0 backends

This allows you to modernize your infrastructure gradually while maintaining compatibility with legacy JSON-RPC 1.0 services.

## 📝 TOML Configuration Examples

For production deployments, TOML configuration provides a declarative approach to define your proxy setup. See the `exemples/` folder for complete configuration files:

### Simple Load Balancer (`exemples/load-balancer.toml`)
Load balance requests across multiple nodes with equal weights.

### Method-Based Routing (`exemples/method-routing.toml`) 
Route specific JSON-RPC methods to different backend services (e.g., archive node for historical queries).

### Complex Configuration with Health Checks (`exemples/health-checks.toml`)
Advanced setup with periodic health checks and fallback mechanisms.

### Production Examples

- **Bitcoin Node Load Balancer**: `exemples/bitcoin-nodes.toml`
- **MEV Protection Proxy**: `exemples/mev-protection.toml` 
- **Solana Archive Router**: `exemples/solana-routing.toml`

See [SCRIPTING.md](SCRIPTING.md) for additional configuration patterns and scripting examples.

## 🔧 Built-in Configurations

Lobster comes with several pre-built configurations available in both TOML and Scala script formats:

### Bitcoin Node Load Balancer

**TOML Configuration**: See `exemples/bitcoin-nodes.toml`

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

**TOML Configuration**: See `exemples/mev-protection.toml`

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

**TOML Configuration**: See `exemples/solana-routing.toml`

**Scala Script (`solana-proxy.sc`):**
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

For more configuration examples and patterns, see [SCRIPTING.md](SCRIPTING.md).

## 🚀 Production Deployment

### Standalone Application

1. **Build the application:**
   ```bash
   sbt assembly
   ```

2. **Create your configuration file:**
   ```bash
   # Use one of the provided examples as a starting point
   cp exemples/load-balancer.toml config.toml
   
   # Or create your own configuration
   cat > config.toml << 'EOF'
   host = "0.0.0.0"
   port = 8082
   log = "INFO"
   telemetry = "Yes"

   [remote.refs]
   backend = { type = "Endpoint", name = "backend", uri = "http://backend:8545" }

   [remote.root]
   type = "Ref"
   name = "backend"
   EOF
   ```

3. **Run the proxy:**
   ```bash
   java -jar target/lobster-uber.jar config.toml
   
   # Or use one of the provided examples:
   java -jar target/lobster-uber.jar exemples/load-balancer.toml
   ```

### Docker Deployment

1. **Create a Dockerfile:**
   ```dockerfile
   FROM openjdk:21-jre-slim
   COPY target/lobster-uber.jar /app/lobster.jar
   COPY exemples/load-balancer.toml /app/config.toml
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
envsubst < exemples/config.template.toml > config.toml
java -jar target/lobster-uber.jar config.toml
```

Or create a custom template - example `config.template.toml`:
```toml
host = "0.0.0.0"
port = 8082
log = "${LOG_LEVEL:-INFO}"

[remote.refs]
backend = { type = "Endpoint", name = "backend", uri = "${BACKEND_URI}" }

[remote.root]
type = "Ref"
name = "backend"
```

## 🌐 API Reference

### HTTP Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | POST | Main JSON-RPC proxy endpoint |
| `/admin/probes/health` | GET | Health check (returns 200 if all backends healthy) |
| `/admin/probes/healthz` | GET | Liveness probe (always returns 200) |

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
[remote.refs]
# Define reusable remote references
my_endpoint = { type = "Endpoint", name = "backend", uri = "http://backend:8545" }

[remote.root]
# Define the root remote configuration
type = "LoadBalancer"
remotes = [
  { remote = "my_endpoint", weight = 1 }
]
```

#### Remote Types

- **Endpoint**: `{ type = "Endpoint", name = "...", uri = "...", [path = "..."], [authToken = "..."], [version = "V1"|"V2"], [healthDesc = {...}] }`
- **LoadBalancer**: `{ type = "LoadBalancer", remotes = [{ remote = "...", weight = N }] }`
- **Switch**: `{ type = "Switch", remotes = [{ name = "method", remote = "..." }], default = "..." }`
- **FallBack**: `{ type = "FallBack", primary = "...", fallback = "..." }`
- **JrpcFailover**: `{ type = "JrpcFailover", primary = "...", fallback = "...", filter = {...} }`
- **Rewrite**: `{ type = "Rewrite", remote = "...", mapping = { "old_method" = "new_method" } }`
- **Ref**: `{ type = "Ref", name = "reference_name" }` or just `"reference_name"`

### Scala Scripting DSL

For detailed DSL documentation and examples, see **[SCRIPTING.md](SCRIPTING.md)**.

## 📊 Monitoring & Observability

Lobster provides comprehensive OpenTelemetry metrics:

### Metrics

- `lobster.remote.{name}.health`: Health status of each remote (0/1)
- `lobster.remote.{name}.batch.number`: Number of request batches
- `lobster.remote.{name}.batch.duration`: Batch processing time histogram
- `lobster.remote.{name}.request.number`: Total number of requests
