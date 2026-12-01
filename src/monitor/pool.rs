//! Each daemon reuses GLIDE sessions for routine polling of its own cell.

use super::client::{Credentials, open};
use super::{Replication, replication};
use anyhow::Result;
use glide::GlideClient;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::OnceCell;

const MAX_SESSIONS: usize = 1024;

type Session = Arc<OnceCell<GlideClient>>;

struct Entry {
    session: Session,
    last_use: Instant,
}

#[derive(Default)]
struct Cache {
    credentials: Credentials,
    entries: BTreeMap<SocketAddr, Entry>,
}

impl Cache {
    fn session(&mut self, node: SocketAddr, credentials: &Credentials) -> Session {
        if self.credentials != *credentials {
            self.entries.clear();
            self.credentials = credentials.clone();
        }
        let now = Instant::now();
        if let Some(entry) = self.entries.get_mut(&node) {
            entry.last_use = now;
            return entry.session.clone();
        }
        if self.entries.len() >= MAX_SESSIONS {
            self.evict_oldest();
        }
        let session = Session::default();
        self.entries.insert(
            node,
            Entry {
                session: session.clone(),
                last_use: now,
            },
        );
        session
    }

    fn evict_oldest(&mut self) {
        let oldest = self.entries.iter().min_by_key(|(_, entry)| entry.last_use);
        if let Some((&addr, _)) = oldest {
            self.entries.remove(&addr);
        }
    }

    fn discard(&mut self, node: SocketAddr, session: &Session) {
        if self
            .entries
            .get(&node)
            .is_some_and(|entry| Arc::ptr_eq(&entry.session, session))
        {
            self.entries.remove(&node);
        }
    }
}

#[derive(Default)]
pub struct ProbePool(Mutex<Cache>);

impl ProbePool {
    pub async fn probe(&self, node: SocketAddr) -> Result<Replication> {
        let credentials = Credentials::read()?;
        let session = self.0.lock().unwrap().session(node, &credentials);
        let result = match session.get_or_try_init(|| open(node, &credentials)).await {
            Ok(client) => replication(client).await,
            Err(error) => Err(error),
        };
        if result.is_err() {
            self.0.lock().unwrap().discard(node, &session);
        }
        result
    }
}
