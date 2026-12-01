//! Membership, shared monitoring policy and the catalog persisted by each Guardian.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub cell: String,
    pub addr: SocketAddr,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub quorum: usize,
    pub capacity: usize,
    pub down_after_ms: u64,
    pub cell_capacity: BTreeMap<String, usize>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            quorum: 2,
            capacity: 100,
            down_after_ms: 5_000,
            cell_capacity: BTreeMap::new(),
        }
    }
}

impl Settings {
    pub(crate) fn remaining_slots(&self, cell: &str, groups: usize) -> usize {
        self.capacity_for(cell).saturating_sub(groups)
    }

    pub fn capacity_for(&self, cell: &str) -> usize {
        self.cell_capacity
            .get(cell)
            .copied()
            .unwrap_or(self.capacity)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    pub cell: String,
    pub primary: SocketAddr,
    #[serde(default)]
    pub replicas: BTreeSet<SocketAddr>,
    #[serde(default)]
    pub previous_primary: Option<SocketAddr>,
    #[serde(default)]
    pub generation: u64,
}

impl Server {
    fn addresses(&self) -> impl Iterator<Item = &SocketAddr> {
        std::iter::once(&self.primary).chain(&self.replicas)
    }
}

#[derive(Clone, Default, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Shared {
    pub revision: u64,
    pub settings: Settings,
    pub servers: BTreeMap<String, Server>,
}

impl Shared {
    pub fn register(
        &mut self,
        name: &str,
        addr: SocketAddr,
        eligible_cells: &BTreeSet<String>,
    ) -> Result<Server> {
        validate_name(name)?;
        validate_endpoint(addr)?;
        if let Some(existing) = self.servers.get(name) {
            ensure!(
                existing.primary == addr,
                "name already registered at another address"
            );
            return Ok(existing.clone());
        }
        let claimed = self
            .servers
            .values()
            .any(|s| s.addresses().any(|a| *a == addr));
        ensure!(!claimed, "address is already monitored");
        let cell = self.select_cell(eligible_cells)?;
        let server = Server {
            cell,
            primary: addr,
            replicas: BTreeSet::new(),
            previous_primary: None,
            generation: 0,
        };
        self.servers.insert(name.to_owned(), server.clone());
        Ok(server)
    }

    fn select_cell(&self, eligible: &BTreeSet<String>) -> Result<String> {
        let mut counts = BTreeMap::new();
        for server in self.servers.values() {
            *counts.entry(&server.cell).or_insert(0) += 1;
        }
        let mut available = 0;
        let mut selected = None;
        for cell in eligible {
            let used = counts.get(cell).copied().unwrap_or(0);
            let remaining = self.settings.remaining_slots(cell, used);
            if remaining > available {
                available = remaining;
                selected = Some(cell.clone());
            }
        }
        selected.ok_or_else(|| anyhow::anyhow!("no eligible cell has available capacity"))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Term {
    pub counter: u64,
    pub proposer: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Vote {
    #[serde(default)]
    pub term: Term,
    pub generation: u64,
    pub primary: SocketAddr,
    pub candidate: SocketAddr,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Promise {
    pub generation: u64,
    pub term: Term,
    pub accepted: Option<Vote>,
    #[serde(default)]
    pub chosen: Option<Vote>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub id: String,
    pub cell: String,
    pub listen: SocketAddr,
    #[serde(default)]
    pub resp_listen: Option<SocketAddr>,
    #[serde(default)]
    pub discovery_token: Option<String>,
    pub peers: BTreeMap<String, Member>,
    pub coordinator: String,
    pub cluster_token: String,
    #[serde(default)]
    pub shared: Shared,
    #[serde(default)]
    pub votes: BTreeMap<String, Vote>,
    #[serde(default)]
    pub pending: BTreeMap<String, Vote>,
    #[serde(default)]
    pub promises: BTreeMap<String, Promise>,
    #[serde(default)]
    pub ballots: BTreeMap<String, Vote>,
}

impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(self.listen.port() > 0, "listen port must be nonzero");
        self.validate_listeners()?;
        ensure!(
            self.peers.contains_key(&self.coordinator),
            "coordinator absent from roster"
        );
        let local = self
            .peers
            .get(&self.id)
            .ok_or_else(|| anyhow::anyhow!("id absent from roster"))?;
        ensure!(
            local.cell == self.cell,
            "local cell differs from peer roster"
        );
        let mut peer_addresses = BTreeSet::new();
        let mut cells = BTreeSet::new();
        for (id, member) in &self.peers {
            validate_name(id)?;
            validate_name(&member.cell)?;
            validate_endpoint(member.addr)?;
            ensure!(
                peer_addresses.insert(member.addr),
                "duplicate Guardian address"
            );
            cells.insert(member.cell.as_str());
        }
        self.validate_catalog(&cells, peer_addresses)
    }

    fn validate_listeners(&self) -> Result<()> {
        validate_token(&self.cluster_token)?;
        if let Some(token) = &self.discovery_token {
            validate_token(token)?;
            ensure!(
                token != &self.cluster_token,
                "discovery_token must differ from cluster_token"
            );
        }
        if let Some(addr) = self.resp_listen {
            ensure!(
                addr.port() > 0 && addr != self.listen,
                "invalid discovery listener"
            );
            ensure!(
                self.discovery_token.is_some(),
                "resp_listen requires a discovery_token"
            );
        }
        Ok(())
    }

    fn validate_catalog(
        &self,
        cells: &BTreeSet<&str>,
        mut used: BTreeSet<SocketAddr>,
    ) -> Result<()> {
        let settings = &self.shared.settings;
        ensure!(settings.quorum > 0, "quorum must be positive");
        ensure!(settings.down_after_ms > 0, "down_after_ms must be positive");
        for cell in settings.cell_capacity.keys() {
            ensure!(
                cells.contains(cell.as_str()),
                "capacity override for unknown cell {cell}"
            );
        }
        for (name, server) in &self.shared.servers {
            validate_name(name)?;
            ensure!(
                cells.contains(server.cell.as_str()),
                "unknown owner cell for {name}"
            );
            for addr in server.addresses() {
                validate_endpoint(*addr)?;
                ensure!(used.insert(*addr), "duplicate managed endpoint {addr}");
            }
        }
        Ok(())
    }
}

fn validate_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty() && name.trim() == name && !name.chars().any(char::is_control),
        "invalid empty, padded, or control-containing identifier"
    );
    Ok(())
}

pub(crate) fn validate_endpoint(addr: SocketAddr) -> Result<()> {
    let ip = addr.ip();
    ensure!(
        addr.port() != 0 && !ip.is_unspecified() && !ip.is_multicast(),
        "invalid address {addr}"
    );
    Ok(())
}

fn validate_token(token: &str) -> Result<()> {
    ensure!(
        !token.is_empty() && token.len() <= 4096 && token.bytes().all(|b| b.is_ascii_graphic()),
        "token must consist of 1 to 4096 visible ASCII characters"
    );
    Ok(())
}
