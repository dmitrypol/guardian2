//! The catalog coordinator orders policy and placement. Each cell orders its own promotions.
use std::collections::BTreeMap;

use anyhow::{Result, ensure};

use crate::model::{Config, Server, Shared};

pub(crate) fn merge(cfg: &mut Config, incoming: Shared, from_coordinator: bool) -> Result<()> {
    let revision = incoming.revision;
    let newer = revision > cfg.shared.revision;
    ensure!(
        !newer || cfg.id != cfg.coordinator,
        "restore the coordinator's current catalog"
    );
    let authoritative = newer || (revision == cfg.shared.revision && from_coordinator);
    if authoritative {
        cfg.shared.revision = revision;
        cfg.shared.settings = incoming.settings;
    } else if revision == cfg.shared.revision && revision != 0 {
        ensure!(
            cfg.shared.settings == incoming.settings,
            "conflicting policy for catalog revision"
        );
    }
    merge_servers(&mut cfg.shared.servers, incoming.servers, authoritative)?;
    cfg.pending.retain(|name, vote| {
        cfg.shared
            .servers
            .get(name)
            .is_some_and(|s| s.generation == vote.generation)
    });
    Ok(())
}

fn merge_servers(
    servers: &mut BTreeMap<String, Server>,
    incoming: BTreeMap<String, Server>,
    authoritative: bool,
) -> Result<()> {
    for (name, remote) in incoming {
        let Some(local) = servers.get_mut(&name) else {
            if authoritative {
                servers.insert(name, remote);
            }
            continue;
        };
        ensure!(
            local.cell == remote.cell,
            "conflicting assignment for {name}"
        );
        if remote.generation > local.generation {
            let previous = std::mem::replace(local, remote);
            local.replicas.extend(previous.replicas);
            local.replicas.insert(previous.primary);
        } else {
            ensure!(
                remote.generation < local.generation || remote.primary == local.primary,
                "conflicting election outcome for {name}"
            );
            local.replicas.extend(remote.replicas);
            local.replicas.insert(remote.primary);
        }
        local.replicas.remove(&local.primary);
    }
    Ok(())
}
