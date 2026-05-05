<!--
SPDX-FileCopyrightText: 2025 Ledger SAS

SPDX-License-Identifier: Apache-2.0
-->

# Lobster Configuration Examples

This folder contains example TOML configuration files for different use cases.

## Basic Examples

### `simple.toml`
The simplest possible configuration - single endpoint proxy.

### `load-balancer.toml`
Load balance requests across multiple Ethereum nodes with equal weights.

### `method-routing.toml`
Route specific JSON-RPC methods to different backend services (e.g., archive node for historical queries).

### `health-checks.toml`
Advanced setup with periodic health checks and fallback mechanisms.

### `cached.toml`
Caches successful responses from a backend node with a configurable TTL and a global byte budget.

## Production Examples

### `bitcoin-nodes.toml`
Load balancer for Bitcoin nodes with HTTP Basic Authentication.

### `mev-protection.toml`
Complex MEV protection setup that:
- Routes MEV-protected transactions to specialized providers
- Rewrites method names from custom to standard
- Load balances between multiple MEV providers
- Falls back to regular node if MEV providers fail

### `solana-routing.toml`
Routes specific Solana methods to archive nodes while keeping regular traffic on full nodes.

## Template

### `config.template.toml`
Basic template for environment-based configuration using `envsubst`.

## Usage

To use any of these configurations:

```bash
# Build Lobster
sbt assembly

# Run with a specific configuration
java -jar target/lobster-uber.jar docs/topology-examples/load-balancer.toml

# Or copy and modify for your needs
cp docs/topology-examples/load-balancer.toml my-config.toml
# Edit my-config.toml as needed
java -jar target/lobster-uber.jar my-config.toml
```
