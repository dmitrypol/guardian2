//! Identify the complete replication group when a user supplies any one of its endpoints.

use super::{Replication, probe, unreachable};
use anyhow::{Result, bail, ensure};
use std::collections::BTreeSet;
use std::net::SocketAddr;

type Group = (SocketAddr, BTreeSet<SocketAddr>);

pub async fn resolve_registration(endpoint: SocketAddr) -> Result<Group> {
    match probe(endpoint).await {
        Ok(Replication::Primary { replicas }) => Ok((endpoint, replicas.into_iter().collect())),
        Ok(Replication::Replica(info)) => resolve_upstream(endpoint, info.upstream).await,
        Err(error) if unreachable(&error) => Ok((endpoint, BTreeSet::new())),
        Err(error) => Err(error.context("unable to identify the registered server")),
    }
}

async fn resolve_upstream(endpoint: SocketAddr, upstream: SocketAddr) -> Result<Group> {
    ensure!(
        endpoint != upstream,
        "replica reports itself as its upstream"
    );
    match probe(upstream).await {
        Ok(Replication::Primary { replicas }) => {
            ensure!(
                replicas.contains(&endpoint),
                "primary has not confirmed this replica"
            );
            Ok((upstream, replicas.into_iter().collect()))
        }
        Ok(Replication::Replica(_)) => bail!("reported upstream is itself a replica"),
        Err(error) if unreachable(&error) => Ok((upstream, BTreeSet::from([endpoint]))),
        Err(error) => Err(error.context("unable to verify the reported upstream")),
    }
}
