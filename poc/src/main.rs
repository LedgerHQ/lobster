// SPDX-FileCopyrightText: 2025 Ledger SAS
//
// SPDX-License-Identifier: Apache-2.0

use lobster_rs::desc::LobsterDesc;
use lobster_rs::interpreter::Interpreter;
use lobster_rs::server::serve;
use std::net::SocketAddr;
use std::sync::Arc;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: lobster-rs <config.toml>")?;
    let raw = std::fs::read_to_string(&path)?;
    let desc = LobsterDesc::parse_toml(&raw)?;
    let compiled = Arc::new(Interpreter::new(desc.cache).compile(&desc.remote)?);
    let addr: SocketAddr = format!("{}:{}", desc.host, desc.port).parse()?;
    eprintln!("lobster-rs listening on http://{addr}");
    serve(addr, compiled, desc.max_incoming_batch_size).await?;
    Ok(())
}
