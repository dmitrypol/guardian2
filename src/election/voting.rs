//! Durably promise a unique ballot term and never accept two candidates in that term.

use std::time::Duration;

use super::{Ballot, Purpose, freshness, monitored};
use crate::App;
use crate::model::{Config, Promise, Server, Vote};
use crate::monitor::{self, Replication};
use anyhow::{Result, ensure};

pub(crate) fn prepare(app: &App, request: Ballot) -> Result<Promise> {
    app.store.update(|cfg| {
        eligible(cfg, &request)?;
        let next = &request.decision;
        let record = promise(cfg, &request.name, next);
        if record.term < next.term {
            record.term = next.term.clone();
        }
        Ok(record.clone())
    })
}

pub(crate) async fn vote(app: &App, request: Ballot) -> Result<Vote> {
    let cfg = app.store.snapshot();
    let server = eligible(&cfg, &request)?;
    match request.purpose {
        Purpose::Failover { chosen } => {
            validate_failure(app, &request, server, chosen).await?;
            app.store.update(|cfg| accept(cfg, &request))?;
        }
        Purpose::Learn => app.store.update(|cfg| learn(cfg, &request))?,
        Purpose::Restore | Purpose::Repair => witness(app, &request, server).await?,
    }
    Ok(request.decision)
}

async fn validate_failure(
    app: &App,
    request: &Ballot,
    server: &Server,
    chosen: bool,
) -> Result<()> {
    let next = &request.decision;
    ensure!(
        server.replicas.contains(&next.candidate),
        "unknown candidate"
    );
    if chosen {
        return Ok(());
    }
    let window = Duration::from_millis(request.down_after_ms);
    ensure!(
        app.observations.down(&request.name, server, window),
        "no sustained local failure"
    );
    let failed = monitor::probe(server.primary)
        .await
        .is_err_and(|e| monitor::unreachable(&e));
    app.observations.record(&request.name, server, failed);
    ensure!(failed, "primary reachable or probe inconclusive");
    let elapsed = app.observations.elapsed(&request.name, server);
    let limit = freshness(request.down_after_ms, elapsed);
    let candidate = monitor::best_candidate(server.primary, &[next.candidate], limit).await;
    ensure!(candidate.is_some(), "replica ineligible");
    ensure!(
        app.observations.down(&request.name, server, window),
        "failure interrupted"
    );
    Ok(())
}

async fn witness(app: &App, request: &Ballot, server: &Server) -> Result<()> {
    let role = monitor::probe(server.primary).await?;
    match request.purpose {
        Purpose::Restore => ensure!(
            matches!(role,Replication::Replica(info) if info.upstream==request.decision.primary),
            "committed primary does not need restoration"
        ),
        Purpose::Repair => ensure!(
            matches!(role, Replication::Primary { .. }),
            "current primary unavailable"
        ),
        _ => unreachable!(),
    }
    let cfg = app.store.snapshot();
    eligible(&cfg, request)?;
    let accepted = cfg
        .promises
        .get(&request.name)
        .and_then(|p| p.accepted.as_ref());
    ensure!(
        accepted.is_none_or(|v| v.generation != server.generation)
            && !cfg.pending.contains_key(&request.name),
        "later failover in progress"
    );
    Ok(())
}

fn learn(cfg: &mut Config, request: &Ballot) -> Result<()> {
    let server = eligible(cfg, request)?;
    let next = &request.decision;
    ensure!(
        server.replicas.contains(&next.candidate),
        "unknown chosen candidate"
    );
    let record = promise(cfg, &request.name, next);
    ensure!(
        record
            .chosen
            .as_ref()
            .is_none_or(|v| v.candidate == next.candidate),
        "conflicting chosen value"
    );
    if record.accepted.as_ref().is_none_or(|v| v.term < next.term) {
        record.accepted = Some(next.clone());
    }
    if record.term < next.term {
        record.term = next.term.clone();
    }
    record.chosen = Some(next.clone());
    Ok(())
}

fn accept(cfg: &mut Config, request: &Ballot) -> Result<()> {
    eligible(cfg, request)?;
    let next = &request.decision;
    let record = promise(cfg, &request.name, next);
    ensure!(record.term <= next.term, "higher ballot already promised");
    ensure!(
        record
            .chosen
            .as_ref()
            .is_none_or(|v| v.candidate == next.candidate),
        "conflicts with learned value"
    );
    if let Some(last) = &record.accepted {
        ensure!(
            last.term != next.term || last == next,
            "conflicting value for ballot"
        );
    }
    record.term = next.term.clone();
    record.accepted = Some(next.clone());
    Ok(())
}

fn promise<'a>(cfg: &'a mut Config, name: &str, next: &Vote) -> &'a mut Promise {
    let reset = Promise {
        generation: next.generation,
        term: Default::default(),
        accepted: None,
        chosen: None,
    };
    let record = cfg
        .promises
        .entry(name.into())
        .or_insert_with(|| reset.clone());
    if record.generation != next.generation {
        *record = reset;
    }
    record
}

fn eligible<'a>(cfg: &'a Config, request: &Ballot) -> Result<&'a Server> {
    ensure!(cfg.id == request.recipient, "wrong recipient");
    ensure!(
        cfg.coordinator == request.coordinator && cfg.peers == request.peers,
        "roster mismatch"
    );
    let settings = &cfg.shared.settings;
    ensure!(
        settings.down_after_ms == request.down_after_ms && settings.quorum == request.quorum,
        "policy mismatch"
    );
    let next = &request.decision;
    let server = monitored(cfg, &request.name, next.generation)?;
    ensure!(server.cell == cfg.cell, "only owner cell votes");
    match request.purpose {
        Purpose::Restore => ensure!(
            next.candidate == server.primary && server.previous_primary == Some(next.primary),
            "invalid restoration"
        ),
        Purpose::Repair => ensure!(
            server.generation > 0
                && next.primary == server.primary
                && server.replicas.contains(&next.candidate),
            "invalid repair"
        ),
        Purpose::Learn | Purpose::Failover { .. } => {
            ensure!(next.primary == server.primary, "primary changed");
            ensure!(
                cfg.peers
                    .get(&next.term.proposer)
                    .is_some_and(|p| p.cell == server.cell),
                "unknown proposer"
            );
        }
    }
    Ok(server)
}
