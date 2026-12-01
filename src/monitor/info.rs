//! Decode INFO REPLICATION on both Redis and Valkey.

use super::{ReplicaInfo, Replication};
use anyhow::{Context, Result, bail};
use std::collections::{BTreeSet, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;

type Fields<'a> = HashMap<&'a str, &'a str>;

pub(super) fn parse(report: &str) -> Result<Replication> {
    let fields: Fields<'_> = report
        .lines()
        .filter_map(|line| line.split_once(':'))
        .collect();
    match fields.get("role").copied() {
        Some("master" | "primary") => Ok(Replication::Primary {
            replicas: replicas(&fields),
        }),
        Some("slave" | "replica") => Ok(Replication::Replica(replica(&fields)?)),
        role => bail!("unexpected INFO REPLICATION role {role:?}"),
    }
}

fn replicas(fields: &Fields<'_>) -> Vec<SocketAddr> {
    let mut online = BTreeSet::new();
    for (field, value) in fields {
        let index = field
            .strip_prefix("slave")
            .or_else(|| field.strip_prefix("replica"));
        if index
            .and_then(|suffix| suffix.parse::<u32>().ok())
            .is_none()
        {
            continue;
        }
        let details: Fields<'_> = value
            .split(',')
            .filter_map(|item| item.split_once('='))
            .collect();
        if details.get("state") != Some(&"online") {
            continue;
        }
        if let Ok(addr) = endpoint(&details, "ip", "port") {
            online.insert(addr);
        }
    }
    online.into_iter().collect()
}

fn replica(fields: &Fields<'_>) -> Result<ReplicaInfo> {
    let link_down_seconds = match fields.get("master_link_status").copied() {
        Some("up") => 0,
        // Redis reports -1 when it has never linked to its primary.
        Some("down") => value(fields, "master_link_down_since_seconds").unwrap_or(u64::MAX),
        _ => bail!("missing or invalid master_link_status"),
    };
    Ok(ReplicaInfo {
        upstream: endpoint(fields, "master_host", "master_port")?,
        priority: value(fields, "slave_priority")?,
        offset: value(fields, "slave_repl_offset")?,
        sync_in_progress: value::<u32>(fields, "master_sync_in_progress")? != 0,
        link_down_seconds,
    })
}

fn endpoint(fields: &Fields<'_>, host: &str, port: &str) -> Result<SocketAddr> {
    let ip: IpAddr = value(fields, host)?;
    let port: u16 = value(fields, port)?;
    anyhow::ensure!(port > 0, "endpoint has no port");
    Ok(SocketAddr::new(ip, port))
}

fn value<T: FromStr>(fields: &Fields<'_>, key: &str) -> Result<T> {
    fields
        .get(key)
        .and_then(|raw| raw.parse().ok())
        .with_context(|| format!("invalid or absent INFO field {key}"))
}
