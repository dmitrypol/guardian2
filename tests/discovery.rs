use std::fs;
use std::sync::Arc;

use anyhow::Result;
use guardian::{discovery, store::Store};
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const CONFIG: &str = r#"
id = "g"
cell = "west"
listen = "127.0.0.1:29001"
coordinator = "g"
cluster_token = "admin-password"
discovery_token = "example-password"
[peers.g]
cell = "west"
addr = "127.0.0.1:29001"
[shared.servers.cache]
cell = "west"
primary = "127.0.0.1:6300"
replicas = ["127.0.0.1:6301"]
"#;

#[tokio::test]
async fn authenticated_sentinel_client_discovers_live_catalog_changes() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("node.toml");
    fs::write(&path, CONFIG)?;
    let store = Arc::new(Store::open(&path)?);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(discovery::run(listener, store.clone()));
    let mut client = BufReader::new(TcpStream::connect(addr).await?);
    let lookup = ["SENTINEL", "GET-MASTER-ADDR-BY-NAME", "cache"];
    let denied = request(&mut client, &lookup, 1).await?;
    assert!(denied.starts_with("-NOAUTH "));
    assert!(
        request(&mut client, &["AUTH", "admin-password"], 1)
            .await?
            .starts_with("-WRONGPASS ")
    );

    assert_eq!(
        request(&mut client, &["AUTH", "example-password"], 1).await?,
        "+OK\r\n"
    );
    assert_eq!(
        request(&mut client, &lookup, 5).await?,
        "*2\r\n$9\r\n127.0.0.1\r\n$4\r\n6300\r\n"
    );
    store.update(|c| {
        let server = c.shared.servers.get_mut("cache").unwrap();
        let promoted = server.replicas.pop_first().unwrap();
        server.replicas.insert(server.primary);
        server.primary = promoted;
        Ok(())
    })?;
    assert!(
        request(&mut client, &lookup, 5)
            .await?
            .ends_with("6301\r\n")
    );
    let unknown = ["sentinel", "get-master-addr-by-name", "unknown"];
    assert_eq!(request(&mut client, &unknown, 1).await?, "*-1\r\n");
    server.abort();
    Ok(())
}

async fn request(client: &mut BufReader<TcpStream>, args: &[&str], lines: usize) -> Result<String> {
    let mut frame = format!("*{}\r\n", args.len());
    for arg in args {
        frame.push_str(&format!("${}\r\n{arg}\r\n", arg.len()));
    }
    client.get_mut().write_all(frame.as_bytes()).await?;
    let mut response = String::new();
    for _ in 0..lines {
        let read = client.read_line(&mut response).await?;
        assert!(read > 0, "unexpected end of reply");
    }
    Ok(response)
}
