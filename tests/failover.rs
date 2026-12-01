//! A minority must never promote. After quorum returns, the old primary must rejoin as a replica.

mod common;
#[path = "support/server.rs"]
mod server;

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Result, ensure};
use common::Fleet;
use guardian::monitor::{Replication, follow, probe};
use serde_json::json;
use server::Server;
use tokio::time::{Instant, sleep};

#[tokio::test]
async fn failover_requires_a_cell_majority_and_repairs_returning_primary() -> Result<()> {
    let mut fleet = Fleet::new(&["alpha", "alpha", "alpha", "west"], 1, 1200);
    for index in 0..4 {
        fleet.start(index).await;
    }
    let mut primary = Server::start(100).await?;
    let replica = Server::start(100).await?;
    follow(replica.addr, primary.addr).await?;
    let body = json!({"name":"cache","primary": primary.addr});
    let response = fleet.post(2, "/v1/servers", body).await;
    ensure!(response.status().is_success(), "registration failed");
    for index in 0..4 {
        wait_for_discovery(&fleet, index, replica.addr).await?;
    }

    fleet.stop(2);
    fleet.stop(1);
    primary.stop()?;
    sleep(Duration::from_secs(3)).await;
    assert!(matches!(
        probe(replica.addr).await?,
        Replication::Replica(_)
    ));

    fleet.stop(0);
    fleet.start(1).await;
    fleet.start(2).await;
    wait_for_handover(&fleet, replica.addr).await?;
    primary.restart().await?;
    wait_for_follower(primary.addr, replica.addr).await?;

    // Both data servers restart with their original roles. The committed generation wins.
    fleet.stop(1);
    fleet.stop(2);
    primary.stop()?;
    primary.restart().await?;
    follow(replica.addr, primary.addr).await?;
    fleet.start(0).await;
    fleet.start(1).await;
    wait_for_follower(primary.addr, replica.addr).await?;
    assert!(matches!(
        probe(replica.addr).await?,
        Replication::Primary { .. }
    ));
    Ok(())
}

async fn wait_for_follower(node: SocketAddr, leader: SocketAddr) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Replication::Replica(info) = probe(node).await?
            && info.upstream == leader
        {
            return Ok(());
        }
        ensure!(Instant::now() < deadline, "old primary did not rejoin");
        sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_discovery(fleet: &Fleet, index: usize, replica: SocketAddr) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let catalog = fleet.get(index, "/v1/servers").await;
        if catalog["cache"]["replicas"] == json!([replica]) {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "replica not discovered: {catalog}"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_handover(fleet: &Fleet, replica: SocketAddr) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let catalog = fleet.get(1, "/v1/servers").await;
        if catalog["cache"]["primary"] == json!(replica) {
            assert!(matches!(probe(replica).await?, Replication::Primary { .. }));
            return Ok(());
        }
        ensure!(Instant::now() < deadline, "failover timed out: {catalog}");
        sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn another_majority_finishes_a_durable_choice_after_proposer_crashes() -> Result<()> {
    let mut fleet = Fleet::new(&["alpha", "alpha", "alpha"], 2, 400);
    let primary = Server::start(100).await?;
    let chosen = Server::start(100).await?;
    let higher_priority = Server::start(10).await?;
    follow(chosen.addr, primary.addr).await?;
    follow(higher_priority.addr, primary.addr).await?;

    // g0 and g1 learned the value, then g0 crashed before issuing REPLICAOF.
    for id in 0..3 {
        seed_choice(&fleet, id, primary.addr, chosen.addr, higher_priority.addr)?;
    }
    fleet.start(1).await;
    sleep(Duration::from_secs(2)).await;
    assert!(matches!(probe(chosen.addr).await?, Replication::Replica(_)));

    fleet.start(2).await;
    wait_for_handover(&fleet, chosen.addr).await?;
    wait_for_follower(primary.addr, chosen.addr).await?;
    wait_for_follower(higher_priority.addr, chosen.addr).await?;
    Ok(())
}

fn seed_choice(
    fleet: &Fleet,
    id: usize,
    primary: SocketAddr,
    candidate: SocketAddr,
    alternate: SocketAddr,
) -> Result<()> {
    use guardian::model::{Promise, Term, Vote};
    use guardian::store::Store;

    let store = Store::open(&fleet.config(id))?;
    store.update(|cfg| {
        cfg.shared
            .register("cache", primary, &["alpha".to_owned()].into())?;
        let server = cfg.shared.servers.get_mut("cache").unwrap();
        server.replicas.extend([candidate, alternate]);
        cfg.shared.revision = 1;
        if id == 2 {
            return Ok(());
        }
        let term = Term {
            counter: 47,
            proposer: "g0".into(),
        };
        let decision = Vote {
            generation: 0,
            term: term.clone(),
            primary,
            candidate,
        };
        let promise = Promise {
            generation: 0,
            term,
            accepted: Some(decision.clone()),
            chosen: Some(decision),
        };
        cfg.promises.insert("cache".into(), promise);
        Ok(())
    })
}
