//! Contact distinct configured voters directly; stop only after matching replies from a quorum.

use anyhow::{Result, ensure};
use serde::de::DeserializeOwned;
use std::time::Duration;
use tokio::task::JoinSet;

use super::{Ballot, voting};
use crate::App;
use crate::model::{Config, Promise, Vote};

pub(super) async fn promises(
    app: &App,
    cfg: &Config,
    cell: &str,
    ballot: &Ballot,
) -> Result<Vec<Promise>> {
    let mut tasks = JoinSet::new();
    for (id, request) in requests(cfg, cell, ballot) {
        let app = app.clone();
        let endpoint = cfg.peers[&id].addr;
        let local = cfg.id == id;
        tasks.spawn(async move {
            let name = request.name.clone();
            let next = request.decision.clone();
            let reply = if local {
                voting::prepare(&app, request)?
            } else {
                rpc(&app, endpoint, "prepare", &request).await?
            };
            verify_promise(&app, &name, &next, &reply)?;
            Ok(reply)
        });
    }
    gather(tasks, cfg.shared.settings.quorum).await
}

fn verify_promise(app: &App, name: &str, next: &Vote, reply: &Promise) -> Result<()> {
    ensure!(
        reply.generation == next.generation,
        "voter generation changed"
    );
    if reply.term == next.term {
        return Ok(());
    }
    if reply.term > next.term {
        app.store.update(|cfg| {
            if let Some(last) = cfg.ballots.get_mut(name) {
                last.term.counter = last.term.counter.max(reply.term.counter);
            }
            Ok(())
        })?;
    }
    anyhow::bail!("another proposer has a higher ballot");
}

pub(super) async fn approvals(app: &App, cfg: &Config, cell: &str, ballot: &Ballot) -> Result<()> {
    let mut tasks = JoinSet::new();
    for (id, request) in requests(cfg, cell, ballot) {
        let app = app.clone();
        let endpoint = cfg.peers[&id].addr;
        let local = cfg.id == id;
        tasks.spawn(async move {
            let expected = request.decision.clone();
            let result = if local {
                voting::vote(&app, request).await?
            } else {
                rpc(&app, endpoint, "vote", &request).await?
            };
            ensure!(result == expected, "vote for different candidate");
            Ok(result)
        });
    }
    gather(tasks, cfg.shared.settings.quorum).await?;
    Ok(())
}

fn requests(cfg: &Config, cell: &str, ballot: &Ballot) -> Vec<(String, Ballot)> {
    cfg.peers
        .iter()
        .filter(|(_, p)| p.cell == cell)
        .map(|(id, _)| {
            let mut request = ballot.clone();
            request.recipient = id.clone();
            (id.clone(), request)
        })
        .collect()
}

async fn rpc<T: DeserializeOwned>(
    app: &App,
    addr: std::net::SocketAddr,
    method: &str,
    ballot: &Ballot,
) -> Result<T> {
    let response = app
        .http
        .post(format!("http://{addr}/internal/{method}"))
        .bearer_auth(&*app.token)
        .json(ballot)
        .timeout(Duration::from_secs(4))
        .send()
        .await?;
    ensure!(
        response.status().is_success(),
        "voter rejected: {}",
        response.text().await?
    );
    Ok(response.json().await?)
}

async fn gather<T: 'static>(mut tasks: JoinSet<Result<T>>, quorum: usize) -> Result<Vec<T>> {
    let required = quorum.max(tasks.len() / 2 + 1);
    let mut replies = Vec::new();
    let mut reason = String::from("no response");
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(reply)) => replies.push(reply),
            Ok(Err(error)) => reason = error.to_string(),
            Err(error) => reason = error.to_string(),
        }
        if replies.len() >= required {
            return Ok(replies);
        }
    }
    anyhow::bail!(
        "insufficient votes ({} of {}): {reason}",
        replies.len(),
        required
    )
}
