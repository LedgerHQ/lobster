// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

//! Verifies that real Lobster TOML configs generated in `config/gen/*.toml`
//! parse and compile into precomputed `Arc<Remote>` DAGs.

use lobster_rs::desc::LobsterDesc;
use lobster_rs::interpreter::Interpreter;
use std::path::Path;

#[tokio::test]
async fn parses_and_compiles_repo_toml_examples() {
    let examples = [
        "simple.toml",
        "cached.toml",
        "load-balancer.toml",
        "method-routing.toml",
        "method-filter.toml",
        "regexp-routing.toml",
        "query-param-routing.toml",
        "backpressure.toml",
        "multiple-endpoints.toml",
    ];

    for name in examples {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../config/gen")
            .join(name);
        if !path.exists() {
            continue;
        }
        let raw = std::fs::read_to_string(&path).unwrap();
        let desc = LobsterDesc::parse_toml(&raw)
            .unwrap_or_else(|e| panic!("failed to parse {name}: {e}"));
        let compiled = Interpreter::new(desc.cache)
            .compile(&desc.remote)
            .unwrap_or_else(|e| panic!("failed to compile {name}: {e}"));
        assert!(
            !compiled.http_routes.is_empty(),
            "expected at least one HTTP route in {name}"
        );
    }
}
