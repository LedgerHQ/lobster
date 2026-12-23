// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Precomputes a declarative `TopologyDesc` into an immutable `Arc<Remote>` DAG
//! (direct analogue to Scala's `SimpleInterpreter` + `MultiInterpreter`).

use crate::desc::{
    parse_duration, parse_version, BackpressureStrategyDesc, CacheDesc, RemoteDesc,
    RemoteRefOrInline, RoutingMode, TopologyDesc,
};
use crate::model::ProxyError;
use crate::remote::{
    build_http_client, BackpressureRemote, CachedRemote, Check, CoalesceRemote, FallbackRemote,
    HttpClient, HttpRemote, LoadBalancerRemote, MethodFilterRemote, QueryParamSwitchRemote, Remote,
    RewriteRemote, SwitchRemote, TokenBucket,
};
use http::Uri;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Clone)]
pub struct CompiledFrontend {
    pub http_path: Option<String>,
    pub remote: Arc<Remote>,
}

pub struct CompiledTopology {
    /// Contiguous L1-cache-friendly dispatch table (no SipHash per request for typical 1-8 frontends).
    pub http_routes: Vec<(Box<str>, CompiledFrontend)>,
}

impl CompiledTopology {
    #[inline]
    pub fn find_http(&self, path: &str) -> Option<&CompiledFrontend> {
        self.http_routes
            .iter()
            .find(|(p, _)| p.as_ref() == path)
            .map(|(_, fe)| fe)
    }
}

pub struct Interpreter {
    client: HttpClient,
    cache_desc: CacheDesc,
}

impl Interpreter {
    pub fn new(cache_desc: CacheDesc) -> Self {
        Self {
            client: build_http_client(),
            cache_desc,
        }
    }

    pub fn compile(&self, topology: &TopologyDesc) -> Result<CompiledTopology, ProxyError> {
        let mut http_routes = Vec::with_capacity(topology.frontends.len());
        for (_name, fe) in &topology.frontends {
            let Some(ref path) = fe.http_path else {
                continue;
            };
            let mut memo = HashMap::new();
            let remote = self.compile_ref_or_inline(
                &fe.remote,
                &topology.backends,
                fe.expose_metadata,
                &mut memo,
            )?;
            http_routes.push((
                path.clone().into_boxed_str(),
                CompiledFrontend {
                    http_path: Some(path.clone()),
                    remote,
                },
            ));
        }
        Ok(CompiledTopology { http_routes })
    }

    fn compile_ref_or_inline(
        &self,
        node: &RemoteRefOrInline,
        backends: &HashMap<String, RemoteDesc>,
        expose_metadata: bool,
        memo: &mut HashMap<String, Arc<Remote>>,
    ) -> Result<Arc<Remote>, ProxyError> {
        match node {
            RemoteRefOrInline::RefName(name) => {
                self.deref(name, backends, expose_metadata, memo)
            }
            RemoteRefOrInline::Inline(desc) => {
                self.compile_desc(desc, backends, expose_metadata, memo)
            }
        }
    }

    fn deref(
        &self,
        name: &str,
        backends: &HashMap<String, RemoteDesc>,
        expose_metadata: bool,
        memo: &mut HashMap<String, Arc<Remote>>,
    ) -> Result<Arc<Remote>, ProxyError> {
        if let Some(existing) = memo.get(name) {
            return Ok(Arc::clone(existing));
        }
        let desc = backends
            .get(name)
            .ok_or_else(|| ProxyError::Config(format!("undefined backend reference: {name}")))?;
        let compiled = self.compile_desc(desc, backends, expose_metadata, memo)?;
        memo.insert(name.to_owned(), Arc::clone(&compiled));
        Ok(compiled)
    }

    fn compile_desc(
        &self,
        desc: &RemoteDesc,
        backends: &HashMap<String, RemoteDesc>,
        expose_metadata: bool,
        memo: &mut HashMap<String, Arc<Remote>>,
    ) -> Result<Arc<Remote>, ProxyError> {
        match desc {
            RemoteDesc::Ref { name } => self.deref(name, backends, expose_metadata, memo),

            RemoteDesc::HttpEndpoint {
                name,
                uri,
                path,
                auth_token,
                version,
                ..
            } => {
                let full_uri = if path.is_empty() {
                    uri.clone()
                } else {
                    format!("{}{}", uri.trim_end_matches('/'), path)
                };
                let parsed_uri: Uri = full_uri
                    .parse()
                    .map_err(|e| ProxyError::Config(format!("invalid URI {full_uri}: {e}")))?;
                let auth_header = auth_token
                    .as_deref()
                    .and_then(|tok| http::HeaderValue::from_str(&format!("Basic {tok}")).ok());
                Ok(Arc::new(Remote::Http(HttpRemote::new(
                    self.client.clone(),
                    parsed_uri,
                    auth_header,
                    Check::Always,
                    parse_version(version.as_deref()),
                    name.clone(),
                    expose_metadata,
                ))))
            }

            RemoteDesc::LoadBalancer { remotes } => {
                let entries = remotes
                    .iter()
                    .map(|b| {
                        self.compile_ref_or_inline(&b.remote, backends, expose_metadata, memo)
                            .map(|r| (r, b.weight))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Arc::new(Remote::LoadBalancer(LoadBalancerRemote::new(
                    entries,
                ))))
            }

            RemoteDesc::FallBack { primary, fallback } => {
                let p = self.compile_ref_or_inline(primary, backends, expose_metadata, memo)?;
                let f = self.compile_ref_or_inline(fallback, backends, expose_metadata, memo)?;
                Ok(Arc::new(Remote::Fallback(FallbackRemote {
                    primary: p,
                    fallback: f,
                })))
            }

            RemoteDesc::Switch {
                remotes,
                default,
                health_mode,
                routing,
            } => {
                let branches = remotes
                    .iter()
                    .map(|b| {
                        self.compile_ref_or_inline(&b.remote, backends, expose_metadata, memo)
                            .map(|r| (b.name.clone(), r))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let def = self.compile_ref_or_inline(default, backends, expose_metadata, memo)?;
                let sw = match routing {
                    RoutingMode::Exact => SwitchRemote::exact(branches, def, *health_mode),
                    RoutingMode::Regexp => SwitchRemote::regexp(branches, def, *health_mode)?,
                };
                Ok(Arc::new(Remote::Switch(sw)))
            }

            RemoteDesc::QueryParamSwitch {
                key,
                remotes,
                default,
                health_mode,
            } => {
                let branches = remotes
                    .iter()
                    .map(|b| {
                        self.compile_ref_or_inline(&b.remote, backends, expose_metadata, memo)
                            .map(|r| (b.value.clone(), r))
                    })
                    .collect::<Result<HashMap<_, _>, _>>()?;
                let def = self.compile_ref_or_inline(default, backends, expose_metadata, memo)?;
                Ok(Arc::new(Remote::QueryParamSwitch(QueryParamSwitchRemote {
                    key: key.clone(),
                    branches,
                    default: def,
                    health_mode: *health_mode,
                })))
            }

            RemoteDesc::Rewrite { remote, mapping } => {
                let inner = self.compile_ref_or_inline(remote, backends, expose_metadata, memo)?;
                Ok(Arc::new(Remote::Rewrite(RewriteRemote {
                    inner,
                    mapping: mapping.clone(),
                })))
            }

            RemoteDesc::Instrumented { remote, .. } => {
                self.compile_ref_or_inline(remote, backends, expose_metadata, memo)
            }

            RemoteDesc::Cache { remote, ttl, .. } => {
                let inner = self.compile_ref_or_inline(remote, backends, expose_metadata, memo)?;
                let ttl_dur = parse_duration(ttl)?;
                Ok(Arc::new(Remote::Cache(CachedRemote::new(
                    inner,
                    self.cache_desc.max_bytes,
                    ttl_dur,
                ))))
            }

            RemoteDesc::Coalesce { remote, .. } => {
                let inner = self.compile_ref_or_inline(remote, backends, expose_metadata, memo)?;
                Ok(Arc::new(Remote::Coalesce(CoalesceRemote::new(inner))))
            }

            RemoteDesc::Backpressure {
                remote, strategy, ..
            } => {
                let inner = self.compile_ref_or_inline(remote, backends, expose_metadata, memo)?;
                let bucket = match strategy {
                    BackpressureStrategyDesc::TokenBucket { capacity, refresh } => {
                        let interval = parse_duration(&refresh.interval)?;
                        TokenBucket::new(*capacity, interval)
                    }
                };
                Ok(Arc::new(Remote::Backpressure(BackpressureRemote {
                    inner,
                    bucket,
                })))
            }

            RemoteDesc::MethodFilter {
                mode,
                methods,
                remote,
            } => {
                let inner = self.compile_ref_or_inline(remote, backends, expose_metadata, memo)?;
                Ok(Arc::new(Remote::MethodFilter(MethodFilterRemote::new(
                    inner,
                    *mode,
                    methods.clone(),
                )?)))
            }

            RemoteDesc::Deny => Ok(Arc::new(Remote::Deny)),

            RemoteDesc::Unsupported => Err(ProxyError::Config(
                "remote type not yet implemented in HTTP POC".into(),
            )),
        }
    }
}
