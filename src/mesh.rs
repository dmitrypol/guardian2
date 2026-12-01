//! Push/pull gossip between Guardians in the configured voting roster.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::reconcile;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tokio::task::JoinSet;

use crate::App;
use crate::model::{Config, Member, Shared};

type Fingerprint = [u8; 32];

const INTERVAL: Duration = Duration::from_millis(350);

#[derive(Default)]
pub(crate) struct Contacts(Mutex<BTreeMap<String, (Instant, Fingerprint)>>);

impl Contacts {
    fn record(&self, id: String, fingerprint: Fingerprint) {
        self.0
            .lock()
            .unwrap()
            .insert(id, (Instant::now(), fingerprint));
    }

    pub(crate) fn active(&self, cfg: &Config) -> BTreeSet<String> {
        let sweep = cfg.peers.len().div_ceil(3) as u64;
        let ttl = Duration::from_secs(5 + 2 * sweep);
        let mut live: BTreeSet<_> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, (time, _))| time.elapsed() < ttl)
            .map(|(id, _)| id.clone())
            .collect();
        live.insert(cfg.id.clone());
        live
    }

    fn fingerprint(&self, id: &str) -> Option<Fingerprint> {
        self.0.lock().unwrap().get(id).map(|(_, rev)| *rev)
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Digest {
    id: String,
    roster: BTreeMap<String, Member>,
    coordinator: String,
    revision: u64,
    fingerprint: Fingerprint,
    shared: Option<Shared>,
}

impl Digest {
    fn new(cfg: Config, fingerprint: Fingerprint, send_state: bool) -> Self {
        Self {
            fingerprint,
            id: cfg.id,
            roster: cfg.peers,
            coordinator: cfg.coordinator,
            revision: cfg.shared.revision,
            shared: send_state.then_some(cfg.shared),
        }
    }
}

pub(crate) fn receive(app: &App, digest: Digest) -> Result<Digest> {
    let cfg = app.store.snapshot();
    ensure!(
        digest.id != cfg.id && cfg.peers.contains_key(&digest.id),
        "unknown peer"
    );
    ensure!(
        digest.roster == cfg.peers && digest.coordinator == cfg.coordinator,
        "roster mismatch"
    );
    if let Some(shared) = digest.shared {
        ensure!(shared.revision == digest.revision, "invalid revision");
        ensure!(
            fingerprint(&shared) == digest.fingerprint,
            "invalid state fingerprint"
        );
        install(app, shared, digest.id == cfg.coordinator)?;
    }
    app.contacts.record(digest.id, digest.fingerprint);
    let current = app.store.snapshot();
    let current_hash = fingerprint(&current.shared);
    Ok(Digest::new(
        current,
        current_hash,
        current_hash != digest.fingerprint,
    ))
}

fn fingerprint(shared: &Shared) -> Fingerprint {
    let bytes = serde_json::to_vec(shared).expect("catalog contains only serializable fields");
    Sha256::digest(bytes).into()
}

pub(crate) fn install(app: &App, shared: Shared, from_coordinator: bool) -> Result<()> {
    app.store
        .update(|cfg| reconcile::merge(cfg, shared, from_coordinator))
}

pub(crate) async fn run(app: App) {
    let cfg = app.store.snapshot();
    let peers: Vec<_> = cfg
        .peers
        .keys()
        .filter(|id| **id != cfg.id)
        .cloned()
        .collect();
    let mut cursor = 0;
    while !peers.is_empty() {
        let subset = peers
            .iter()
            .cycle()
            .skip(cursor)
            .take(peers.len().min(3))
            .cloned();
        exchange(&app, subset, false).await;
        cursor = (cursor + 3) % peers.len();
        tokio::time::sleep(INTERVAL).await;
    }
}

pub(crate) async fn sync_all(app: &App) -> BTreeSet<String> {
    let cfg = app.store.snapshot();
    let others = cfg.peers.keys().filter(|id| **id != cfg.id).cloned();
    let mut confirmed = exchange(app, others, true).await;
    confirmed.insert(cfg.id);
    confirmed
}

async fn exchange(app: &App, ids: impl Iterator<Item = String>, force: bool) -> BTreeSet<String> {
    let mut tasks = JoinSet::new();
    for id in ids {
        let app = app.clone();
        tasks.spawn(async move {
            let cfg = app.store.snapshot();
            let addr = cfg.peers.get(&id)?.addr;
            let rev = cfg.shared.revision;
            let hash = fingerprint(&cfg.shared);
            let send = force || app.contacts.fingerprint(&id) != Some(hash);
            let digest = Digest::new(cfg, hash, send);
            let url = format!("http://{addr}/internal/gossip");
            let response = app
                .http
                .post(url)
                .bearer_auth(&*app.token)
                .json(&digest)
                .timeout(Duration::from_millis(1200))
                .send()
                .await
                .ok()?;
            let reply: Digest = response.error_for_status().ok()?.json().await.ok()?;
            if reply.id != id {
                return None;
            }
            let revision = reply.revision;
            receive(&app, reply).ok()?;
            (revision >= rev).then_some(id)
        });
    }
    let mut confirmed = BTreeSet::new();
    while let Some(result) = tasks.join_next().await {
        if let Ok(Some(peer)) = result {
            confirmed.insert(peer);
        }
    }
    confirmed
}
