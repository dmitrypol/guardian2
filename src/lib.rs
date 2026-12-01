//! Multi-cell Guardian daemon.
pub mod discovery;
pub mod model;
pub mod monitor;
pub mod store;

mod api;
mod catalog;
mod config_status;
mod election;
mod mesh;
mod reconcile;
mod stats;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::Client;
use tokio::net::TcpListener;

use catalog::Change;
use election::Observations;
use mesh::Contacts;
use store::Store;

#[derive(Clone)]
struct App {
    store: Arc<Store>,
    http: Client,
    token: Arc<str>,
    observations: Arc<Observations>,
    probes: Arc<monitor::ProbePool>,
    actions: Arc<election::Actions>,
    contacts: Arc<Contacts>,
}

impl App {
    fn new(store: Arc<Store>, token: String) -> Result<Self> {
        let http = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(8))
            .build()?;
        Ok(Self {
            store,
            http,
            token: token.into(),
            observations: Arc::default(),
            probes: Arc::default(),
            actions: Arc::default(),
            contacts: Arc::default(),
        })
    }
}

/// Open this instance's TOML and run until the process receives SIGINT.
pub async fn run(path: &Path) -> Result<()> {
    let store = Arc::new(Store::open(path)?);
    let cfg = store.snapshot();
    let listener = TcpListener::bind(cfg.listen)
        .await
        .context("bind Guardian listener")?;
    if cfg.id == cfg.coordinator && cfg.shared.revision == 0 {
        store.update(|cfg| {
            cfg.shared.revision = 1;
            Ok(())
        })?;
    }
    start_discovery(cfg.resp_listen, store.clone()).await?;
    let app = App::new(store, cfg.cluster_token)?;
    let gossip = tokio::spawn(mesh::run(app.clone()));
    let monitor = tokio::spawn(election::run(app.clone()));
    eprintln!(
        "Guardian {} (cell {}) listening on {}",
        cfg.id, cfg.cell, cfg.listen
    );
    axum::serve(listener, api::router(app))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    gossip.abort();
    monitor.abort();
    Ok(())
}

async fn start_discovery(addr: Option<std::net::SocketAddr>, store: Arc<Store>) -> Result<()> {
    let resp = match addr {
        Some(addr) => Some(
            TcpListener::bind(addr)
                .await
                .context("bind RESP listener")?,
        ),
        None => None,
    };
    if let Some(listener) = resp {
        tokio::spawn(async move {
            if let Err(error) = discovery::run(listener, store).await {
                eprintln!("RESP listener stopped: {error:#}");
            }
        });
    }
    Ok(())
}
