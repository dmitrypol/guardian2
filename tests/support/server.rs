//! A Redis-compatible process with its own data directory and ephemeral loopback port.

use anyhow::{Context, Result, ensure};
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tempfile::{TempDir, tempdir};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep};

pub(super) struct Server {
    pub(super) addr: SocketAddr,
    priority: u32,
    child: Option<Child>,
    dir: TempDir,
}

impl Server {
    pub(super) async fn start(priority: u32) -> Result<Self> {
        Self::start_with_config(priority, false).await
    }

    pub(super) async fn start_with_config(priority: u32, file: bool) -> Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let addr = listener.local_addr()?;
        let mut server = Self {
            addr,
            priority,
            child: None,
            dir: tempdir()?,
        };
        if file {
            std::fs::write(server.dir.path().join("server.conf"), "")?;
        }
        drop(listener);
        server.restart().await?;
        Ok(server)
    }

    pub(super) async fn restart(&mut self) -> Result<()> {
        ensure!(self.child.is_none(), "server already running");
        let bin = std::env::var("VALKEY_SERVER").unwrap_or_else(|_| "valkey-server".into());
        let mut command = Command::new(bin);
        if self.dir.path().join("server.conf").is_file() {
            command.arg("server.conf");
        }
        let child = command
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                &self.addr.port().to_string(),
            ])
            .args([
                "--repl-diskless-sync-delay",
                "0",
                "--save",
                "",
                "--appendonly",
                "no",
            ])
            .args(["--replica-priority", &self.priority.to_string()])
            .current_dir(self.dir.path())
            .stdout(Stdio::null())
            .spawn()
            .context("set VALKEY_SERVER to a valkey-server or redis-server executable")?;
        self.child = Some(child);
        let deadline = Instant::now() + Duration::from_secs(10);
        while TcpStream::connect(self.addr).await.is_err() {
            let status = self.child.as_mut().unwrap().try_wait()?;
            ensure!(status.is_none(), "server exited at startup: {status:?}");
            ensure!(Instant::now() < deadline, "server startup timed out");
            sleep(Duration::from_millis(25)).await;
        }
        Ok(())
    }

    pub(super) fn stop(&mut self) -> Result<()> {
        if let Some(mut child) = self.child.take() {
            child.kill()?;
            child.wait()?;
        }
        Ok(())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
