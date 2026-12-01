use std::collections::BTreeSet;
use std::fs;
use std::net::SocketAddr;

use anyhow::Result;
use guardian::store::Store;
use tempfile::tempdir;

const CONFIG: &str = r#"
id = "west-1"
cell = "west"
listen = "127.0.0.1:29001"
coordinator = "west-1"
cluster_token = "integration-token"

[peers.west-1]
cell = "west"
addr = "127.0.0.1:29001"

[peers.east-1]
cell = "east"
addr = "127.0.0.1:29002"

[shared.settings]
quorum = 1
capacity = 1
down_after_ms = 3000
cell_capacity = { west = 2 }
"#;

#[test]
fn places_once_by_remaining_capacity_and_recovers_the_catalog() -> Result<()> {
    let directory = tempdir()?;
    let path = directory.path().join("guardian.toml");
    fs::write(&path, CONFIG)?;
    let store = Store::open(&path)?;
    let eligible = BTreeSet::from(["east".into(), "west".into()]);
    let register = |name: &str, port: u16| {
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        store.update(|config| config.shared.register(name, addr, &eligible))
    };
    assert_eq!(register("cache", 6300)?.cell, "west");
    assert_eq!(register("other", 6301)?.cell, "east");
    assert_eq!(register("third", 6302)?.cell, "west");
    assert_eq!(register("cache", 6300)?.cell, "west");
    assert!(register("full", 6303).is_err());
    assert!(register("alias", 6300).is_err());
    assert!(register("cache", 6304).is_err());
    drop(store);
    let restored = Store::open(&path)?.snapshot();
    assert_eq!(restored.shared.servers.len(), 3);
    assert_eq!(restored.shared.servers["other"].primary.port(), 6301);
    Ok(())
}

#[test]
fn rejected_updates_leave_disk_and_memory_unchanged() -> Result<()> {
    let directory = tempdir()?;
    let path = directory.path().join("guardian.toml");
    fs::write(&path, CONFIG)?;
    let store = Store::open(&path)?;
    let result = store.update(|config| {
        config.shared.settings.quorum = 0;
        Ok(())
    });
    assert!(result.is_err());
    assert_eq!(fs::read_to_string(path)?, CONFIG);
    assert_eq!(store.snapshot().shared.settings.quorum, 1);
    Ok(())
}

#[test]
fn one_writer_owns_a_config_through_atomic_replacements() -> Result<()> {
    let directory = tempdir()?;
    let path = directory.path().join("guardian.toml");
    fs::write(&path, CONFIG)?;
    let store = Store::open(&path)?;
    store.update(|config| {
        config.shared.settings.capacity = 40;
        Ok(())
    })?;
    assert!(Store::open(&path).is_err());
    drop(store);
    assert_eq!(Store::open(&path)?.snapshot().shared.settings.capacity, 40);
    Ok(())
}

#[test]
fn concurrent_registration_never_overbooks_a_cell() -> Result<()> {
    let directory = tempdir()?;
    let path = directory.path().join("guardian.toml");
    fs::write(&path, CONFIG)?;
    let store = Store::open(&path)?;
    let eligible = BTreeSet::from(["west".into()]);
    std::thread::scope(|scope| {
        let mut threads = Vec::new();
        for index in 0..8 {
            let name = format!("cache-{index}");
            let addr = SocketAddr::from(([127, 0, 0, 1], 6400 + index));
            let store = &store;
            let eligible = &eligible;
            threads.push(scope.spawn(move || {
                store.update(|config| config.shared.register(&name, addr, eligible))
            }));
        }
        let accepted = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .filter(Result::is_ok);
        assert_eq!(accepted.count(), 2);
    });
    drop(store);
    assert_eq!(Store::open(&path)?.snapshot().shared.servers.len(), 2);
    Ok(())
}
