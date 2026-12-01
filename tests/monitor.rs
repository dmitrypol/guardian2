//! Exercises the RESP monitoring and topology operations against a real local data server.
#[path = "support/server.rs"]
mod server;
use anyhow::{Result, ensure};
use glide::{
    CustomCommand, GlideClient, GlideClientConfiguration, InfoSection, NodeDiscoveryMode,
    ServerManagementCommands,
};
use guardian::monitor::{
    ProbePool, Replication, best_candidate, follow, probe, promote, resolve_registration,
    unreachable,
};
use server::Server;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::process::Command;
use std::time::Duration;
use tokio::time::{Instant, sleep};

#[tokio::test]
async fn discovers_ranks_and_reconfigures_real_replicas() -> Result<()> {
    let primary = Server::start(100).await?;
    let preferred = Server::start(10).await?;
    let disabled = Server::start(0).await?;
    let replicas = [disabled.addr, preferred.addr];
    for replica in replicas {
        follow(replica, primary.addr).await?;
    }
    wait_for_replicas(primary.addr, &replicas).await?;
    let freshness = Duration::from_secs(30);
    assert_eq!(
        best_candidate(primary.addr, &replicas, freshness).await,
        Some(preferred.addr)
    );
    assert_eq!(
        best_candidate(primary.addr, &[disabled.addr], freshness).await,
        None
    );
    assert!(promote(preferred.addr, disabled.addr).await.is_err());
    assert!(promote(disabled.addr, primary.addr).await.is_err());
    promote(preferred.addr, primary.addr).await?;
    promote(preferred.addr, primary.addr).await?;
    follow(disabled.addr, preferred.addr).await?;
    follow(primary.addr, preferred.addr).await?;
    wait_for_replicas(preferred.addr, &[primary.addr, disabled.addr]).await?;
    let address = preferred.addr;
    drop(preferred);
    assert!(unreachable(&probe(address).await.unwrap_err()));
    Ok(())
}

#[tokio::test]
async fn credentials_error_is_not_an_outage_vote() -> Result<()> {
    if let Ok(addr) = std::env::var("GUARDIAN_TEST_PROTECTED_SERVER") {
        let result = probe(addr.parse()?).await;
        if std::env::var("GUARDIAN_VALKEY_PASSWORD")?.as_str() == "monitor-test" {
            assert!(matches!(result?, Replication::Primary { .. }));
        } else {
            assert!(!unreachable(&result.unwrap_err()));
        }
        return Ok(());
    }
    let primary = Server::start(100).await?;
    let config = GlideClientConfiguration::with_address("127.0.0.1", primary.addr.port())
        .node_discovery_mode(NodeDiscoveryMode::Static);
    let admin = GlideClient::connect(config).await?;
    admin
        .custom_command(&["CONFIG", "SET", "requirepass", "monitor-test"])
        .await?;
    let error = probe(primary.addr).await.unwrap_err();
    assert!(
        !unreachable(&error),
        "reachable server marked down: {error:#}"
    );
    for password in ["monitor-test", "wrong-password"] {
        let output = Command::new(std::env::current_exe()?)
            .args(["--exact", "credentials_error_is_not_an_outage_vote"])
            .env("GUARDIAN_TEST_PROTECTED_SERVER", primary.addr.to_string())
            .env("GUARDIAN_VALKEY_PASSWORD", password)
            .env("GUARDIAN_VALKEY_USERNAME", "default")
            .output()?;
        ensure!(
            output.status.success(),
            "credential subprocess failed: {}",
            String::from_utf8_lossy(&output.stdout)
        );
    }
    Ok(())
}
#[tokio::test]
async fn data_servers_keep_their_committed_roles_on_restart() -> Result<()> {
    let mut original = Server::start_with_config(100, true).await?;
    let mut candidate = Server::start_with_config(100, true).await?;
    follow(candidate.addr, original.addr).await?;
    candidate.stop()?;
    candidate.restart().await?;
    wait_for_replicas(original.addr, &[candidate.addr]).await?;
    promote(candidate.addr, original.addr).await?;
    follow(original.addr, candidate.addr).await?;
    candidate.stop()?;
    candidate.restart().await?;
    original.stop()?;
    original.restart().await?;
    wait_for_replicas(candidate.addr, &[original.addr]).await?;
    Ok(())
}

#[tokio::test]
async fn registration_from_a_replica_identifies_its_group() -> Result<()> {
    let mut primary = Server::start(100).await?;
    let first = Server::start(100).await?;
    let second = Server::start(100).await?;
    follow(first.addr, primary.addr).await?;
    follow(second.addr, primary.addr).await?;
    wait_for_replicas(primary.addr, &[first.addr, second.addr]).await?;
    let group = (primary.addr, BTreeSet::from([first.addr, second.addr]));
    assert_eq!(resolve_registration(first.addr).await?, group);
    assert_eq!(resolve_registration(primary.addr).await?, group);
    primary.stop()?;
    assert_eq!(
        resolve_registration(second.addr).await?,
        (primary.addr, BTreeSet::from([second.addr]))
    );
    assert_eq!(
        resolve_registration(primary.addr).await?,
        (primary.addr, BTreeSet::new())
    );
    Ok(())
}

#[tokio::test]
async fn polling_reuses_the_same_connection_and_recovers_after_restart() -> Result<()> {
    let mut server = Server::start(100).await?;
    let pool = ProbePool::default();
    let config = GlideClientConfiguration::with_address("127.0.0.1", server.addr.port());
    let admin = GlideClient::connect(config).await?;
    pool.probe(server.addr).await?;
    let connections = connections_received(&admin).await?;
    for _ in 0..5 {
        pool.probe(server.addr).await?;
    }
    assert_eq!(connections_received(&admin).await?, connections);
    server.stop()?;
    assert!(pool.probe(server.addr).await.is_err());
    server.restart().await?;
    assert!(matches!(
        pool.probe(server.addr).await?,
        Replication::Primary { .. }
    ));
    Ok(())
}

async fn connections_received(client: &GlideClient) -> Result<u64> {
    let info = client.info_sections(&[InfoSection::Stats]).await?;
    let field = info
        .lines()
        .find_map(|line| line.strip_prefix("total_connections_received:"));
    Ok(field.unwrap().parse()?)
}

async fn wait_for_replicas(primary: SocketAddr, expected: &[SocketAddr]) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Replication::Primary { replicas } = probe(primary).await?
            && expected.iter().all(|node| replicas.contains(node))
        {
            return Ok(());
        }
        ensure!(Instant::now() < deadline, "replication timed out");
        sleep(Duration::from_millis(40)).await;
    }
}
