//! Read-only Sentinel service discovery for RESP2 clients.

mod protocol;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::timeout;

use crate::model::{Config, Server};
use crate::store::Store;
use protocol::{Reply, read_request};

const CLIENT_LIMIT: usize = 256;
const IDLE_LIMIT: Duration = Duration::from_secs(300);
const WRONG_ARGS: Reply = Reply::Error("ERR unknown command or wrong number of arguments");

pub async fn run(listener: TcpListener, store: Arc<Store>) -> Result<()> {
    let connections = Arc::new(Semaphore::new(CLIENT_LIMIT));
    loop {
        let permit = connections.clone().acquire_owned().await?;
        let (socket, _) = listener.accept().await?;
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            let _permit = permit;
            let _ = serve(socket, &store).await;
        });
    }
}

async fn serve(socket: TcpStream, store: &Store) -> Result<()> {
    let mut socket = BufReader::new(socket);
    let mut authenticated = false;
    loop {
        let args = timeout(IDLE_LIMIT, read_request(&mut socket)).await??;
        let reply = store.read(|config| dispatch(&args, &mut authenticated, config));
        let mut bytes = Vec::new();
        reply.encode(&mut bytes);
        timeout(IDLE_LIMIT, socket.get_mut().write_all(&bytes)).await??;
    }
}

fn dispatch(args: &[String], authenticated: &mut bool, config: &Config) -> Reply {
    let (cmd, args) = args
        .split_first()
        .expect("parser enforces nonempty commands");
    if cmd.eq_ignore_ascii_case("auth") {
        *authenticated = match args {
            [password] => Some(password) == config.discovery_token.as_ref(),
            [user, password] => {
                user == "default" && Some(password) == config.discovery_token.as_ref()
            }
            _ => return WRONG_ARGS,
        };
        return match *authenticated {
            true => Reply::Status("OK"),
            false => Reply::Error("WRONGPASS invalid username or password"),
        };
    }
    if !*authenticated {
        return Reply::Error("NOAUTH Authentication required");
    }
    match (cmd.to_ascii_uppercase().as_str(), args) {
        ("PING", []) => Reply::Status("PONG"),
        ("PING", [value]) => Reply::Bulk(value.clone()),
        ("SENTINEL", [subcommand, args @ ..]) => sentinel(config, subcommand, args),
        _ => WRONG_ARGS,
    }
}

fn sentinel(config: &Config, cmd: &str, args: &[String]) -> Reply {
    let servers = &config.shared.servers;
    match (cmd.to_ascii_uppercase().as_str(), args) {
        ("GET-MASTER-ADDR-BY-NAME" | "GET-PRIMARY-ADDR-BY-NAME", [name]) => servers
            .get(name)
            .map(|s| endpoint(s.primary))
            .unwrap_or(Reply::NullArray),
        ("MASTERS" | "PRIMARIES", []) => {
            let all = servers.iter().map(|(name, s)| primary(config, name, s));
            Reply::Array(all.collect())
        }
        (sub @ ("MASTER" | "PRIMARY" | "REPLICAS" | "SLAVES"), [name]) => {
            let Some(server) = servers.get(name) else {
                return Reply::Error("ERR No such master with that name");
            };
            match sub {
                "MASTER" | "PRIMARY" => primary(config, name, server),
                _ => Reply::Array(
                    server
                        .replicas
                        .iter()
                        .map(|a| replica(*a, server))
                        .collect(),
                ),
            }
        }
        _ => WRONG_ARGS,
    }
}

fn endpoint(addr: SocketAddr) -> Reply {
    Reply::Array(vec![
        Reply::Bulk(addr.ip().to_string()),
        Reply::Bulk(addr.port().to_string()),
    ])
}

fn primary(config: &Config, name: &str, server: &Server) -> Reply {
    let peers = config
        .peers
        .values()
        .filter(|peer| peer.cell == server.cell)
        .count();
    fields([
        ("name", name.to_owned()),
        ("ip", server.primary.ip().to_string()),
        ("port", server.primary.port().to_string()),
        ("flags", "master".into()),
        ("config-epoch", server.generation.to_string()),
        ("quorum", config.shared.settings.quorum.to_string()),
        ("num-slaves", server.replicas.len().to_string()),
        ("num-other-sentinels", peers.saturating_sub(1).to_string()),
    ])
}

fn replica(addr: SocketAddr, server: &Server) -> Reply {
    fields([
        ("name", addr.to_string()),
        ("ip", addr.ip().to_string()),
        ("port", addr.port().to_string()),
        ("flags", "slave".into()),
        ("master-host", server.primary.ip().to_string()),
        ("master-port", server.primary.port().to_string()),
    ])
}

fn fields<const N: usize>(entries: [(&str, String); N]) -> Reply {
    let mut values = Vec::with_capacity(entries.len() * 2);
    for (key, value) in entries {
        values.push(Reply::Bulk(key.to_owned()));
        values.push(Reply::Bulk(value));
    }
    Reply::Array(values)
}
