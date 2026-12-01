//! Connect GLIDE to one exact endpoint, including a read-only replica.

use anyhow::{Error, Result, anyhow, bail, ensure};
use glide::{
    CustomCommand, GlideClient, GlideClientConfiguration, GlideError, NodeDiscoveryMode,
    ProtocolVersion,
};
use std::env::{self, VarError};
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::{error::Elapsed, timeout};

const IO_TIMEOUT: Duration = Duration::from_millis(750);

#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Credentials {
    username: Option<String>,
    password: Option<String>,
}

impl Credentials {
    pub(super) fn read() -> Result<Self> {
        let password = optional_env("GUARDIAN_VALKEY_PASSWORD")?;
        let username = optional_env("GUARDIAN_VALKEY_USERNAME")?;
        ensure!(
            username.is_none() || password.is_some(),
            "GUARDIAN_VALKEY_USERNAME requires GUARDIAN_VALKEY_PASSWORD"
        );
        Ok(Self { username, password })
    }

    async fn authenticate(&self, client: &GlideClient) -> Result<()> {
        // Explicit AUTH preserves WRONGPASS; a failed authenticated GLIDE handshake may surface
        // as a timeout while the background client reconnects, causing an incorrect down vote.
        let Some(password) = self.password.as_deref() else {
            return Ok(());
        };
        match self.username.as_deref() {
            Some(user) => client.custom_command(&["AUTH", user, password]).await?,
            None => client.custom_command(&["AUTH", password]).await?,
        };
        Ok(())
    }
}

pub fn unreachable(error: &Error) -> bool {
    if let Some(failure) = error.downcast_ref::<io::Error>() {
        return matches!(
            failure.kind(),
            ErrorKind::TimedOut
                | ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionAborted
                | ErrorKind::ConnectionReset
                | ErrorKind::HostUnreachable
                | ErrorKind::NetworkUnreachable
                | ErrorKind::NotConnected
                | ErrorKind::BrokenPipe
        );
    }
    error.is::<Elapsed>()
        || matches!(
            error.downcast_ref::<GlideError>(),
            Some(GlideError::Timeout(_))
        )
}

pub(super) async fn connect(node: SocketAddr) -> Result<GlideClient> {
    open(node, &Credentials::read()?).await
}

pub(super) async fn open(node: SocketAddr, credentials: &Credentials) -> Result<GlideClient> {
    let config = GlideClientConfiguration::with_address(node.ip().to_string(), node.port())
        .node_discovery_mode(NodeDiscoveryMode::Static)
        .protocol(ProtocolVersion::RESP2)
        .connection_timeout(IO_TIMEOUT)
        .request_timeout(IO_TIMEOUT);
    let handshake = timeout(IO_TIMEOUT, GlideClient::connect(config)).await;
    let error = match handshake {
        Ok(Ok(client)) => {
            credentials.authenticate(&client).await?;
            return Ok(client);
        }
        Ok(Err(error)) => Error::new(error),
        Err(timeout) => Error::new(timeout),
    };
    // A successful TCP fallback leaves the handshake failure inconclusive. Its flattened
    // error must not be reclassified as the transport timeout that led us to check TCP.
    timeout(IO_TIMEOUT, TcpStream::connect(node)).await??;
    Err(anyhow!(
        "GLIDE handshake failed at reachable {node}: {error}"
    ))
}

fn optional_env(name: &str) -> Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(VarError::NotPresent) => Ok(None),
        Err(VarError::NotUnicode(_)) => bail!("{name} must contain UTF-8"),
    }
}
