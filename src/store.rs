//! Serialized read/modify/write transactions on a node's TOML configuration file.

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{Context, Result};
use tempfile::NamedTempFile;

use crate::model::Config;

struct Current {
    config: Config,
    directory_synced: bool,
}

pub struct Store {
    path: PathBuf,
    directory: File,
    _writer_lock: File,
    current: Mutex<Current>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let path = path
            .canonicalize()
            .with_context(|| format!("open {}", path.display()))?;
        let directory = File::open(path.parent().context("config path needs a parent")?)?;
        let lock = lock_config(&path)?;
        let contents = fs::read_to_string(&path)?;
        let config: Config = toml::from_str(&contents).context("parse Guardian TOML")?;
        config.validate()?;
        Ok(Self {
            path,
            directory,
            _writer_lock: lock,
            current: Mutex::new(Current {
                config,
                directory_synced: true,
            }),
        })
    }

    pub(crate) fn read<T>(&self, read: impl FnOnce(&Config) -> T) -> T {
        let current = self.current.lock().expect("store mutex poisoned");
        read(&current.config)
    }

    pub fn snapshot(&self) -> Config {
        self.read(Config::clone)
    }

    pub fn update<T>(&self, operation: impl FnOnce(&mut Config) -> Result<T>) -> Result<T> {
        let mut current = self.current.lock().expect("store mutex poisoned");
        let mut next = current.config.clone();
        let result = operation(&mut next)?;
        if next != current.config {
            next.validate()?;
            replace_file(&self.path, &next)?;
            current.config = next;
            current.directory_synced = false;
        }
        if !current.directory_synced {
            self.directory.sync_all().context("sync config directory")?;
            current.directory_synced = true;
        }
        Ok(result)
    }
}

fn lock_config(path: &Path) -> Result<File> {
    let mut name = OsString::from(path);
    name.push(".lock");
    let lock = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(name)?;
    lock.try_lock()
        .context("config already in use or cannot be locked")?;
    Ok(lock)
}

fn replace_file(path: &Path, next: &Config) -> Result<()> {
    let parent = path.parent().context("config path needs a parent")?;
    let contents = toml::to_string_pretty(next)?;
    let mut file = NamedTempFile::new_in(parent)?;
    file.write_all(contents.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist(path)
        .context("replace local Guardian config")?;
    Ok(())
}
