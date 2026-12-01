//! Serialize role changes independently for each monitored replication group.

use std::collections::BTreeSet;
use std::sync::Mutex;

use anyhow::{Result, ensure};

#[derive(Default)]
pub(crate) struct Actions(Mutex<BTreeSet<String>>);

impl Actions {
    pub(super) fn start<'a>(&'a self, name: &str) -> Result<InProgress<'a>> {
        let inserted = self.0.lock().unwrap().insert(name.to_owned());
        ensure!(inserted, "another topology change is running for {name}");
        Ok(InProgress {
            actions: self,
            name: name.to_owned(),
        })
    }
}

pub(super) struct InProgress<'a> {
    actions: &'a Actions,
    name: String,
}

impl Drop for InProgress<'_> {
    fn drop(&mut self) {
        self.actions.0.lock().unwrap().remove(&self.name);
    }
}
