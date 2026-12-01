//! Process harness shared by the cluster and failover integration tests.
#![allow(dead_code)]

use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use reqwest::{Client, Response};
use serde_json::Value;
use tempfile::TempDir;
use tokio::time::{Instant, sleep};

pub const TOKEN: &str = "integration-test";
pub struct Fleet {
    dir: TempDir,
    addrs: Vec<SocketAddr>,
    children: Vec<Option<Child>>,
    http: Client,
}

impl Fleet {
    pub fn new(cells: &[&str], quorum: usize, down_after_ms: u64) -> Self {
        let reservations: Vec<_> = cells
            .iter()
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<_> = reservations
            .iter()
            .map(|s| s.local_addr().unwrap())
            .collect();
        let dir = tempfile::tempdir().unwrap();
        let mut roster = String::new();
        for (i, cell) in cells.iter().enumerate() {
            roster += &format!("[peers.g{i}]\ncell='{cell}'\naddr='{}'\n", addrs[i]);
        }
        for (i, cell) in cells.iter().enumerate() {
            let file = format!(
                "id='g{i}'\ncell='{cell}'\nlisten='{}'\ncoordinator='g0'\n\
                cluster_token='{TOKEN}'\n{roster}[shared.settings]\n\
                quorum={quorum}\ndown_after_ms={down_after_ms}\n",
                addrs[i]
            );
            std::fs::write(dir.path().join(format!("g{i}.toml")), file).unwrap();
        }
        let http = Client::builder()
            .timeout(Duration::from_secs(12))
            .no_proxy()
            .build()
            .unwrap();
        Self {
            dir,
            addrs,
            children: cells.iter().map(|_| None).collect(),
            http,
        }
    }

    pub fn config(&self, i: usize) -> PathBuf {
        self.dir.path().join(format!("g{i}.toml"))
    }

    pub async fn start(&mut self, i: usize) {
        let child = Command::new(env!("CARGO_BIN_EXE_guardian"))
            .arg("--config")
            .arg(self.config(i))
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        self.children[i] = Some(child);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let status = self.children[i].as_mut().unwrap().try_wait().unwrap();
            assert!(
                status.is_none(),
                "Guardian exited before accepting requests: {status:?}"
            );
            let ready = self
                .http
                .get(self.url(i, "/v1/config"))
                .bearer_auth(TOKEN)
                .send()
                .await;
            if ready.is_ok_and(|r| r.status().is_success()) {
                return;
            }
            assert!(Instant::now() < deadline, "Guardian did not become ready");
            sleep(Duration::from_millis(40)).await;
        }
    }

    pub fn stop(&mut self, i: usize) {
        if let Some(mut child) = self.children[i].take() {
            let _ = child.kill();
            child.wait().unwrap();
        }
    }

    pub fn url(&self, i: usize, path: &str) -> String {
        format!("http://{}{path}", self.addrs[i])
    }

    pub async fn get(&self, i: usize, path: &str) -> Value {
        self.http
            .get(self.url(i, path))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    pub async fn post(&self, i: usize, path: &str, body: Value) -> Response {
        self.http
            .post(self.url(i, path))
            .bearer_auth(TOKEN)
            .json(&body)
            .send()
            .await
            .unwrap()
    }

    pub async fn put(&self, i: usize, path: &str, body: Value) -> Response {
        self.http
            .put(self.url(i, path))
            .bearer_auth(TOKEN)
            .json(&body)
            .send()
            .await
            .unwrap()
    }
}

impl Drop for Fleet {
    fn drop(&mut self) {
        for i in 0..self.children.len() {
            self.stop(i);
        }
    }
}
