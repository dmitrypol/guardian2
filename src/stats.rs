//! Count physical endpoints once per replication group, regardless of cell voter count.
use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::model::Config;

#[derive(Default, Serialize)]
pub(crate) struct CellStats {
    groups: usize,
    servers: usize,
    capacity: usize,
    available: usize,
    guardians: usize,
    reachable_guardians: usize,
}

#[derive(Serialize)]
pub(crate) struct Stats {
    revision: u64,
    total_groups: usize,
    total_servers: usize,
    cells: BTreeMap<String, CellStats>,
}

impl Stats {
    pub(crate) fn from_catalog(cfg: &Config, active: &BTreeSet<String>) -> Self {
        let mut cells = BTreeMap::<String, CellStats>::new();
        for (id, member) in &cfg.peers {
            let cell = cells.entry(member.cell.clone()).or_default();
            cell.guardians += 1;
            cell.reachable_guardians += usize::from(active.contains(id));
            cell.capacity = cfg.shared.settings.capacity_for(&member.cell);
        }
        for server in cfg.shared.servers.values() {
            let cell = cells.get_mut(&server.cell).expect("validated cell");
            cell.groups += 1;
            cell.servers += 1 + server.replicas.len();
        }
        for (name, cell) in &mut cells {
            cell.available = cfg.shared.settings.remaining_slots(name, cell.groups);
        }
        Self {
            revision: cfg.shared.revision,
            total_groups: cfg.shared.servers.len(),
            total_servers: cells.values().map(|c| c.servers).sum(),
            cells,
        }
    }
}
