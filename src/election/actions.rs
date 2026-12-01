//! Per-generation single-decree Paxos. A proposer adopts the highest previously accepted value.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result, ensure};

use super::{Action, Ballot, Purpose, freshness, monitored, quorum};
use crate::model::{Config, Server, Term, Vote};
use crate::{App, Change, monitor};

pub(super) async fn act(app: &App, action: Action) -> Result<()> {
    let _guard = app.actions.start(action.name())?;
    let config = app.store.snapshot();
    match action {
        Action::Elect {
            name,
            generation,
            outage_ms,
        } => {
            elect(
                app,
                &config,
                &name,
                generation,
                Duration::from_millis(outage_ms),
            )
            .await
        }
        Action::Restore { name, generation } => {
            let server = monitored(&config, &name, generation)?;
            let old = server
                .previous_primary
                .context("missing previous primary")?;
            let decision = witness(server, old, server.primary);
            reconcile(app, &config, &name, decision, Purpose::Restore).await
        }
        Action::Repair {
            name,
            generation,
            node,
        } => {
            let server = monitored(&config, &name, generation)?;
            let decision = witness(server, server.primary, node);
            reconcile(app, &config, &name, decision, Purpose::Repair).await
        }
    }
}

async fn elect(
    app: &App,
    cfg: &Config,
    name: &str,
    generation: u64,
    outage: Duration,
) -> Result<()> {
    let server = monitored(cfg, name, generation)?;
    let mut decision = begin_round(app, name, server)?;
    let mut ballot = ballot(cfg, name, &decision, Purpose::Failover { chosen: false });
    let promises = quorum::promises(app, cfg, &server.cell, &ballot).await?;
    let learned = promises.iter().find_map(|p| p.chosen.clone());
    let highest = promises
        .into_iter()
        .filter_map(|p| p.accepted)
        .max_by_key(|v| v.term.clone());
    let chosen = learned
        .as_ref()
        .or_else(|| cfg.pending.get(name).filter(|p| p.generation == generation));
    let prior = highest.as_ref().or(chosen);
    decision.candidate = match prior {
        Some(vote) => vote.candidate,
        None => {
            let limit = freshness(cfg.shared.settings.down_after_ms, outage);
            let nodes: Vec<_> = server.replicas.iter().copied().collect();
            monitor::best_candidate(server.primary, &nodes, limit)
                .await
                .context("no eligible replica")?
        }
    };
    ensure!(
        chosen.is_none_or(|v| v.candidate == decision.candidate),
        "conflicting chosen value"
    );
    ballot.purpose = Purpose::Failover {
        chosen: chosen.is_some(),
    };
    ballot.decision = decision.clone();
    quorum::approvals(app, cfg, &server.cell, &ballot).await?;
    ballot.purpose = Purpose::Learn;
    quorum::approvals(app, cfg, &server.cell, &ballot).await?;
    app.store.update(|current| {
        check_current(current, cfg, name, &decision)?;
        current.pending.insert(name.into(), decision.clone());
        Ok(())
    })?;
    monitor::promote(decision.candidate, decision.primary).await?;
    app.publish(Change::Promoted {
        name: name.to_owned(),
        generation,
        candidate: decision.candidate,
    })
    .await?;
    Ok(())
}

async fn reconcile(
    app: &App,
    cfg: &Config,
    name: &str,
    decision: Vote,
    purpose: Purpose,
) -> Result<()> {
    let server = monitored(cfg, name, decision.generation)?;
    let ballot = ballot(cfg, name, &decision, purpose);
    quorum::approvals(app, cfg, &server.cell, &ballot).await?;
    let current = app.store.snapshot();
    check_current(&current, cfg, name, &decision)?;
    match purpose {
        Purpose::Restore => monitor::promote(decision.candidate, decision.primary).await,
        Purpose::Repair => monitor::follow(decision.candidate, decision.primary).await,
        _ => unreachable!(),
    }
}

fn check_current(current: &Config, expected: &Config, name: &str, decision: &Vote) -> Result<()> {
    let server = monitored(current, name, decision.generation)?;
    ensure!(server.cell == current.cell, "owner changed");
    ensure!(
        current.shared.settings == expected.shared.settings,
        "policy changed"
    );
    Ok(())
}

fn witness(server: &Server, primary: SocketAddr, candidate: SocketAddr) -> Vote {
    Vote {
        generation: server.generation,
        term: Term::default(),
        primary,
        candidate,
    }
}

fn begin_round(app: &App, name: &str, server: &Server) -> Result<Vote> {
    app.store.update(|cfg| {
        monitored(cfg, name, server.generation)?;
        let last = cfg.ballots.get(name).map(|v| v.term.counter).unwrap_or(0);
        let observed = cfg.promises.get(name).map(|p| p.term.counter).unwrap_or(0);
        let counter = last
            .max(observed)
            .checked_add(1)
            .context("term exhausted")?;
        let term = Term {
            counter,
            proposer: cfg.id.clone(),
        };
        let decision = Vote {
            generation: server.generation,
            term,
            primary: server.primary,
            candidate: server.primary,
        };
        cfg.ballots.insert(name.into(), decision.clone());
        Ok(decision)
    })
}

fn ballot(config: &Config, name: &str, decision: &Vote, purpose: Purpose) -> Ballot {
    Ballot {
        name: name.into(),
        decision: decision.clone(),
        purpose,
        recipient: String::new(),
        coordinator: config.coordinator.clone(),
        peers: config.peers.clone(),
        down_after_ms: config.shared.settings.down_after_ms,
        quorum: config.shared.settings.quorum,
    }
}
