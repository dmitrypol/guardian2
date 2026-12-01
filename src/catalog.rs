//! Serialize assignment and policy changes at the configured catalog coordinator.
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use crate::App;
use crate::mesh;
use crate::model::{Config, Settings, Shared};

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Change {
    Register {
        name: String,
        primary: SocketAddr,
        replicas: BTreeSet<SocketAddr>,
    },
    Settings(Settings),
    Discover {
        name: String,
        generation: u64,
        replicas: BTreeSet<SocketAddr>,
    },
    Promoted {
        name: String,
        generation: u64,
        candidate: SocketAddr,
    },
}

impl App {
    pub(crate) async fn publish(&self, change: Change) -> Result<Shared> {
        let cfg = self.store.snapshot();
        if matches!(change, Change::Promoted { .. }) {
            return self.store.update(|cfg| {
                apply(cfg, change, &BTreeSet::new())?;
                Ok(cfg.shared.clone())
            });
        }
        if let Change::Discover { ref name, .. } = change {
            let server = cfg.shared.servers.get(name).context("unknown server")?;
            ensure!(
                server.cell == cfg.cell,
                "only the owner cell may discover replicas"
            );
        }
        if cfg.id == cfg.coordinator {
            return self.commit_change(change).await;
        }
        let addr = cfg.peers[&cfg.coordinator].addr;
        let url = format!("http://{addr}/internal/change");
        let response = self
            .http
            .post(url)
            .bearer_auth(&*self.token)
            .json(&change)
            .send()
            .await
            .context("catalog coordinator unavailable")?;
        ensure!(
            response.status().is_success(),
            "coordinator rejected change: {}",
            response.text().await?
        );
        let shared: Shared = response.json().await?;
        mesh::install(self, shared.clone(), true)?;
        Ok(shared)
    }

    pub(crate) async fn commit_change(&self, change: Change) -> Result<Shared> {
        let cfg = self.store.snapshot();
        ensure!(
            cfg.id == cfg.coordinator,
            "this Guardian is not the catalog coordinator"
        );
        let mut confirmed = BTreeSet::new();
        if matches!(change, Change::Register { .. }) {
            confirmed = mesh::sync_all(self).await;
        }
        self.store.update(|cfg| {
            let before = cfg.shared.clone();
            apply(cfg, change, &confirmed)?;
            if cfg.shared != before {
                cfg.shared.revision = before
                    .revision
                    .checked_add(1)
                    .context("revision exhausted")?;
            }
            Ok(cfg.shared.clone())
        })
    }
}

fn apply(cfg: &mut Config, change: Change, confirmed: &BTreeSet<String>) -> Result<()> {
    match change {
        Change::Register {
            name,
            primary,
            replicas,
        } => {
            let eligible = eligible_cells(cfg, confirmed);
            cfg.shared.register(&name, primary, &eligible)?;
            cfg.shared
                .servers
                .get_mut(&name)
                .expect("registered group")
                .replicas
                .extend(replicas);
        }
        Change::Settings(settings) => cfg.shared.settings = settings,
        Change::Discover {
            name,
            generation,
            replicas,
        } => {
            let server = cfg
                .shared
                .servers
                .get_mut(&name)
                .context("unknown server")?;
            ensure!(generation == server.generation, "stale discovery");
            server.replicas.extend(replicas);
        }
        Change::Promoted {
            name,
            generation,
            candidate,
        } => {
            record_promotion(cfg, &name, generation, candidate)?;
        }
    }
    Ok(())
}

fn record_promotion(
    cfg: &mut Config,
    name: &str,
    generation: u64,
    candidate: SocketAddr,
) -> Result<()> {
    let intent = cfg
        .pending
        .get(name)
        .context("missing durable promotion decision")?;
    let server = cfg.shared.servers.get_mut(name).context("unknown server")?;
    ensure!(
        server.cell == cfg.cell
            && generation == server.generation
            && intent.generation == generation
            && intent.primary == server.primary
            && intent.candidate == candidate,
        "obsolete promotion"
    );
    ensure!(
        server.replicas.remove(&candidate),
        "candidate is not a known replica"
    );
    server.replicas.insert(server.primary);
    server.previous_primary = Some(server.primary);
    server.primary = candidate;
    server.generation = generation.checked_add(1).context("generation exhausted")?;
    cfg.pending.remove(name);
    Ok(())
}

fn eligible_cells(cfg: &Config, confirmed: &BTreeSet<String>) -> BTreeSet<String> {
    let mut counts = BTreeMap::<String, (usize, usize)>::new();
    for (id, member) in &cfg.peers {
        let (total, live) = counts.entry(member.cell.clone()).or_default();
        *total += 1;
        *live += usize::from(confirmed.contains(id));
    }
    counts
        .into_iter()
        .filter(|(_, (total, live))| *live >= cfg.shared.settings.quorum && *live > total / 2)
        .map(|(cell, _)| cell)
        .collect()
}
