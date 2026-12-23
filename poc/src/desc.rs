// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Declarative TOML configuration AST matching Lobster's `config/gen/*.toml` schema.

use crate::model::{ProxyError, Version};
use serde::Deserialize;
use std::collections::HashMap;
use std::time::Duration;

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LobsterDesc {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_host")]
    pub admin_host: String,
    #[serde(default = "default_admin_port")]
    pub admin_port: u16,
    #[serde(default = "default_max_batch_size")]
    pub max_incoming_batch_size: usize,
    #[serde(default)]
    pub cache: CacheDesc,
    pub remote: TopologyDesc,
}

fn default_host() -> String {
    "0.0.0.0".to_owned()
}
fn default_port() -> u16 {
    8082
}
fn default_admin_port() -> u16 {
    18082
}
fn default_max_batch_size() -> usize {
    100
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CacheDesc {
    #[serde(default = "default_cache_max_bytes")]
    pub max_bytes: u64,
}

impl Default for CacheDesc {
    fn default() -> Self {
        Self {
            max_bytes: default_cache_max_bytes(),
        }
    }
}

fn default_cache_max_bytes() -> u64 {
    64 * 1024 * 1024
}

#[derive(Debug, Clone, Deserialize)]
pub struct TopologyDesc {
    #[serde(default)]
    pub backends: HashMap<String, RemoteDesc>,
    pub frontends: HashMap<String, FrontendDesc>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FrontendDesc {
    pub http_path: Option<String>,
    pub ws_path: Option<String>,
    pub remote: RemoteRefOrInline,
    #[serde(default)]
    pub expose_metadata: bool,
}

/// Supports both `"backend_name"` string shorthands and inline `{ type = "...", ... }` tables.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum RemoteRefOrInline {
    RefName(String),
    Inline(Box<RemoteDesc>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
pub enum RoutingMode {
    #[default]
    Exact,
    Regexp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
pub enum SwitchHealthMode {
    #[default]
    AlwaysEnabled,
    AnyHealthy,
    AllHealthy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum MethodFilterMode {
    Allow,
    Deny,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WeightedBranchDesc {
    pub remote: RemoteRefOrInline,
    pub weight: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MethodBranchDesc {
    pub name: String,
    pub remote: RemoteRefOrInline,
}

#[derive(Debug, Clone, Deserialize)]
pub struct QueryParamBranchDesc {
    pub value: String,
    pub remote: RemoteRefOrInline,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum BackpressureStrategyDesc {
    TokenBucket {
        capacity: u64,
        refresh: RefreshDesc,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub struct RefreshDesc {
    pub interval: String,
    pub time: Option<String>,
    pub zone: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum RemoteDesc {
    #[serde(rename_all = "camelCase")]
    HttpEndpoint {
        name: String,
        uri: String,
        #[serde(default)]
        path: String,
        #[serde(default)]
        auth_token: Option<String>,
        #[serde(default)]
        version: Option<String>,
        #[serde(default)]
        timeout: Option<String>,
    },
    LoadBalancer {
        remotes: Vec<WeightedBranchDesc>,
    },
    FallBack {
        primary: RemoteRefOrInline,
        fallback: RemoteRefOrInline,
    },
    #[serde(rename_all = "camelCase")]
    Switch {
        remotes: Vec<MethodBranchDesc>,
        default: RemoteRefOrInline,
        #[serde(default)]
        health_mode: SwitchHealthMode,
        #[serde(default)]
        routing: RoutingMode,
    },
    #[serde(rename_all = "camelCase")]
    QueryParamSwitch {
        key: String,
        remotes: Vec<QueryParamBranchDesc>,
        default: RemoteRefOrInline,
        #[serde(default)]
        health_mode: SwitchHealthMode,
    },
    Rewrite {
        remote: RemoteRefOrInline,
        mapping: HashMap<String, String>,
    },
    Instrumented {
        name: String,
        remote: RemoteRefOrInline,
    },
    Cache {
        name: String,
        remote: RemoteRefOrInline,
        ttl: String,
    },
    Coalesce {
        name: String,
        remote: RemoteRefOrInline,
    },
    Backpressure {
        name: String,
        remote: RemoteRefOrInline,
        strategy: BackpressureStrategyDesc,
    },
    MethodFilter {
        mode: MethodFilterMode,
        methods: Vec<String>,
        remote: RemoteRefOrInline,
    },
    Deny,
    Ref {
        name: String,
    },
    /// Catch-all for variants not yet wired in the HTTP POC (e.g. WsEndpoint, JrpcFailover).
    #[serde(other)]
    Unsupported,
}

impl LobsterDesc {
    pub fn parse_toml(input: &str) -> Result<Self, ProxyError> {
        toml::from_str(input).map_err(|e| ProxyError::Config(e.to_string()))
    }
}

pub fn parse_version(v: Option<&str>) -> Version {
    match v {
        Some("V1") | Some("v1") => Version::V1,
        _ => Version::V2,
    }
}

/// Parses Lobster duration strings like `"60s"`, `"5m"`, `"24h"`, `"500ms"`.
pub fn parse_duration(s: &str) -> Result<Duration, ProxyError> {
    let s = s.trim();
    if let Some(ms) = s.strip_suffix("ms") {
        let n: u64 = ms
            .trim()
            .parse()
            .map_err(|_| ProxyError::Config(format!("invalid duration: {s}")))?;
        Ok(Duration::from_millis(n))
    } else if let Some(sec) = s.strip_suffix('s') {
        let n: u64 = sec
            .trim()
            .parse()
            .map_err(|_| ProxyError::Config(format!("invalid duration: {s}")))?;
        Ok(Duration::from_secs(n))
    } else if let Some(min) = s.strip_suffix('m') {
        let n: u64 = min
            .trim()
            .parse()
            .map_err(|_| ProxyError::Config(format!("invalid duration: {s}")))?;
        Ok(Duration::from_secs(n * 60))
    } else if let Some(hr) = s.strip_suffix('h') {
        let n: u64 = hr
            .trim()
            .parse()
            .map_err(|_| ProxyError::Config(format!("invalid duration: {s}")))?;
        Ok(Duration::from_secs(n * 3600))
    } else {
        Err(ProxyError::Config(format!("unsupported duration unit: {s}")))
    }
}
