//! Redis and Valkey monitoring and topology changes over GLIDE.

mod client;
mod info;
mod pool;
mod registration;

pub use pool::ProbePool;
pub use registration::resolve_registration;

use client::connect;
pub use client::unreachable;

use anyhow::{Context, Result, ensure};
use glide::{CustomCommand, GlideClient, InfoSection, ServerManagementCommands};
use std::cmp::Reverse;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::task::JoinSet;

#[derive(Debug, Clone)]
pub struct ReplicaInfo {
    pub upstream: SocketAddr,
    pub priority: u32,
    pub offset: u64,
    pub sync_in_progress: bool,
    pub link_down_seconds: u64,
}

impl ReplicaInfo {
    fn promotable(&self, old: SocketAddr) -> bool {
        self.upstream == old && self.priority > 0 && !self.sync_in_progress
    }
}

#[derive(Debug, Clone)]
pub enum Replication {
    Primary { replicas: Vec<SocketAddr> },
    Replica(ReplicaInfo),
}

pub async fn probe(node: SocketAddr) -> Result<Replication> {
    let client = connect(node).await?;
    replication(&client).await
}

pub async fn best_candidate(
    primary: SocketAddr,
    replicas: &[SocketAddr],
    max_link_down: Duration,
) -> Option<SocketAddr> {
    let mut probes = JoinSet::new();
    for &node in replicas {
        probes.spawn(async move { (node, probe(node).await) });
    }
    let mut candidates = Vec::new();
    while let Some(result) = probes.join_next().await {
        let Ok((node, Ok(Replication::Replica(info)))) = result else {
            continue;
        };
        if info.promotable(primary) && info.link_down_seconds <= max_link_down.as_secs() {
            candidates.push((info.priority, Reverse(info.offset), node));
        }
    }
    candidates.into_iter().min().map(|(_, _, node)| node)
}

/// The caller must hold the cell's durable authorization for this specific candidate.
pub async fn promote(candidate: SocketAddr, old: SocketAddr) -> Result<()> {
    ensure!(candidate != old, "candidate is the old primary");
    let client = connect(candidate).await?;
    let Replication::Replica(replica) = replication(&client).await? else {
        return persist_role(&client).await;
    };
    ensure!(replica.promotable(old), "candidate no longer eligible");
    client.custom_command(&["REPLICAOF", "NO", "ONE"]).await?;
    let role = replication(&client).await?;
    ensure!(
        matches!(role, Replication::Primary { .. }),
        "promotion unconfirmed"
    );
    persist_role(&client).await
}

/// Apply a committed primary change to a known member of the replication group.
pub async fn follow(node: SocketAddr, primary: SocketAddr) -> Result<()> {
    ensure!(node != primary, "a primary cannot follow itself");
    let client = connect(node).await?;
    let role = replication(&client).await?;
    if matches!(role, Replication::Replica(info) if info.upstream == primary) {
        return persist_role(&client).await;
    }
    let destination = probe(primary).await?;
    ensure!(
        matches!(destination, Replication::Primary { .. }),
        "target is not a primary"
    );
    let ip = primary.ip().to_string();
    let port = primary.port().to_string();
    client.custom_command(&["REPLICAOF", &ip, &port]).await?;
    let role = replication(&client).await?;
    ensure!(
        matches!(role, Replication::Replica(info) if info.upstream == primary),
        "replication change unconfirmed"
    );
    persist_role(&client).await
}

async fn replication(client: &GlideClient) -> Result<Replication> {
    let report = client.info_sections(&[InfoSection::Replication]).await?;
    info::parse(&report)
}

async fn persist_role(client: &GlideClient) -> Result<()> {
    let info = client.info_sections(&[InfoSection::Server]).await?;
    let file = info
        .lines()
        .find_map(|line| line.strip_prefix("config_file:"))
        .context("server did not identify its config file")?;
    if file.is_empty() {
        return Ok(());
    }
    client
        .config_rewrite()
        .await
        .context("role applied but CONFIG REWRITE failed")
}
