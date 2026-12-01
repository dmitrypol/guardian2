//! Guardians monitor their own cell. Only a sustained transport failure can open a ballot.

mod actions;
mod locks;
mod quorum;
mod voting;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;
use tokio::time::sleep;

use crate::model::{Config, Member, Server, Vote};
use crate::monitor::{self, Replication};
use crate::{App, Change};

pub(crate) use locks::Actions;
pub(crate) use voting::{prepare, vote};

const POLL_INTERVAL: Duration = Duration::from_millis(300);
const CONCURRENT_CHECKS: usize = 32;

#[derive(Default)]
pub(crate) struct Observations {
    failures: Mutex<BTreeMap<String, (SocketAddr, u64, Instant)>>,
    diagnostics: Mutex<BTreeMap<String, Instant>>,
}

impl Observations {
    fn record(&self, name: &str, server: &Server, unreachable: bool) {
        let mut failures = self.failures.lock().unwrap();
        if !unreachable {
            failures.remove(name);
            return;
        }
        let observation = failures
            .entry(name.to_owned())
            .or_insert_with(|| (server.primary, server.generation, Instant::now()));
        if observation.0 != server.primary || observation.1 != server.generation {
            *observation = (server.primary, server.generation, Instant::now());
        }
    }

    fn elapsed(&self, name: &str, server: &Server) -> Duration {
        let failures = self.failures.lock().unwrap();
        failures
            .get(name)
            .filter(|(addr, generation, _)| {
                *addr == server.primary && *generation == server.generation
            })
            .map(|(_, _, start)| start.elapsed())
            .unwrap_or_default()
    }

    fn report(&self, name: &str, error: &anyhow::Error) {
        let mut entries = self.diagnostics.lock().unwrap();
        if entries
            .get(name)
            .is_some_and(|t| t.elapsed() < Duration::from_secs(10))
        {
            return;
        }
        eprintln!("Guardian topology change for {name}: {error:#}");
        entries.insert(name.into(), Instant::now());
    }

    pub(crate) fn down(&self, name: &str, server: &Server, window: Duration) -> bool {
        self.elapsed(name, server) >= window
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Ballot {
    name: String,
    purpose: Purpose,
    decision: Vote,
    recipient: String,
    coordinator: String,
    peers: BTreeMap<String, Member>,
    down_after_ms: u64,
    quorum: usize,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
enum Purpose {
    Failover { chosen: bool },
    Learn,
    Restore,
    Repair,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Action {
    Restore {
        name: String,
        generation: u64,
    },
    Elect {
        name: String,
        generation: u64,
        outage_ms: u64,
    },
    Repair {
        name: String,
        generation: u64,
        node: SocketAddr,
    },
}

impl Action {
    fn name(&self) -> &str {
        match self {
            Self::Elect { name, .. } | Self::Restore { name, .. } | Self::Repair { name, .. } => {
                name
            }
        }
    }
}

pub(crate) async fn run(app: App) {
    loop {
        let config = app.store.snapshot();
        let mut tasks = JoinSet::new();
        for (name, server) in &config.shared.servers {
            if server.cell != config.cell {
                continue;
            }
            if tasks.len() >= CONCURRENT_CHECKS {
                tasks.join_next().await;
            }
            tasks.spawn(inspect(app.clone(), name.clone(), server.clone()));
        }

        tasks.join_all().await;
        sleep(POLL_INTERVAL).await;
    }
}

async fn inspect(app: App, name: String, server: Server) {
    let result = app.probes.probe(server.primary).await;
    let failed = result.as_ref().is_err_and(monitor::unreachable);
    app.observations.record(&name, &server, failed);
    let (window, recovery) = app.store.read(|config| {
        let window = Duration::from_millis(config.shared.settings.down_after_ms);
        let learned = config
            .promises
            .get(&name)
            .is_some_and(|p| p.generation == server.generation && p.chosen.is_some());
        (window, learned || config.pending.contains_key(&name))
    });
    let down = failed && app.observations.down(&name, &server, window);
    if (down || recovery) && !server.replicas.is_empty() {
        let elapsed = app.observations.elapsed(&name, &server);
        let outage_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        let action = Action::Elect {
            name: name.clone(),
            generation: server.generation,
            outage_ms,
        };
        dispatch(&app, action).await;
    }
    match result {
        Ok(Replication::Primary { replicas }) => {
            supervise_replicas(&app, &name, &server, replicas).await
        }
        Ok(Replication::Replica(info)) if Some(info.upstream) == server.previous_primary => {
            dispatch(
                &app,
                Action::Restore {
                    name,
                    generation: server.generation,
                },
            )
            .await;
        }
        _ => {}
    }
}

async fn supervise_replicas(app: &App, name: &str, server: &Server, replicas: Vec<SocketAddr>) {
    let discovered: BTreeSet<_> = replicas.into_iter().collect();
    if !discovered.is_subset(&server.replicas) {
        let change = Change::Discover {
            name: name.to_owned(),
            generation: server.generation,
            replicas: discovered.clone(),
        };
        let _ = app.publish(change).await;
    }
    if server.generation == 0 {
        return;
    }
    for &node in server.replicas.difference(&discovered) {
        let needs_repair = match app.probes.probe(node).await {
            Ok(Replication::Primary { .. }) => true,
            Ok(Replication::Replica(info)) => info.upstream != server.primary,
            Err(_) => false,
        };
        if needs_repair {
            let action = Action::Repair {
                name: name.into(),
                generation: server.generation,
                node,
            };
            dispatch(app, action).await;
        }
    }
}

async fn dispatch(app: &App, action: Action) {
    let name = action.name().to_owned();
    let config = app.store.snapshot();
    let active = app.contacts.active(&config);
    let peers: Vec<_> = config
        .peers
        .iter()
        .filter(|(id, peer)| peer.cell == config.cell && active.contains(*id))
        .map(|(id, _)| id)
        .collect();
    // Time slots reduce simultaneous proposals. Safety comes from durable promises, not clocks.
    let seconds = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let index = (seconds / 3) as usize % peers.len();
    if peers[index] != &config.id {
        return;
    }
    if let Err(error) = actions::act(app, action).await {
        app.observations.report(&name, &error);
    }
}

fn monitored<'a>(config: &'a Config, name: &str, generation: u64) -> Result<&'a Server> {
    let server = config
        .shared
        .servers
        .get(name)
        .ok_or_else(|| anyhow::anyhow!("unknown monitored server"))?;
    anyhow::ensure!(server.generation == generation, "stale generation");
    Ok(server)
}

fn freshness(window_ms: u64, outage: Duration) -> Duration {
    Duration::from_millis(window_ms.saturating_mul(10)).saturating_add(outage)
}
