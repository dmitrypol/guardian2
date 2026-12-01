use anyhow::{Result, bail};
use std::{env, path::PathBuf};

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let flag = args.next();
    if flag.as_deref() == Some("--help".as_ref()) {
        println!("Usage: guardian --config <node.toml>");
        return Ok(());
    }
    let path = args.next().map(PathBuf::from);
    if flag.as_deref() != Some("--config".as_ref()) || path.is_none() || args.next().is_some() {
        bail!("usage: guardian --config <node.toml>");
    }
    guardian::run(&path.unwrap()).await
}
