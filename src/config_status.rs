//! Compare live policy reports against the Guardian answering the request.
use std::collections::BTreeMap;
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::App;
use crate::model::Settings;

#[derive(Deserialize)]
struct Policy {
    id: String,
    revision: u64,
    settings: Settings,
}

#[derive(Default, Serialize)]
pub(crate) struct Report {
    reachable: bool,
    matches: bool,
    revision: Option<u64>,
}

#[derive(Serialize)]
pub(crate) struct Status {
    reference: String,
    consistent: bool,
    nodes: BTreeMap<String, Report>,
}

pub(crate) async fn read(State(app): State<App>) -> Json<Status> {
    let cfg = app.store.snapshot();
    let mut nodes: BTreeMap<_, _> = cfg
        .peers
        .keys()
        .map(|id| (id.clone(), Report::default()))
        .collect();
    nodes.insert(
        cfg.id.clone(),
        Report {
            reachable: true,
            matches: true,
            revision: Some(cfg.shared.revision),
        },
    );
    let mut reads = JoinSet::new();
    for (id, member) in cfg.peers {
        if id == cfg.id {
            continue;
        }
        let request = app
            .http
            .get(format!("http://{}/v1/config", member.addr))
            .bearer_auth(&*app.token)
            .timeout(Duration::from_secs(2));
        reads.spawn(async move {
            let response = request.send().await.ok()?.error_for_status().ok()?;
            let policy: Policy = response.json().await.ok()?;
            (policy.id == id).then_some(policy)
        });
    }
    while let Some(result) = reads.join_next().await {
        if let Ok(Some(policy)) = result {
            let matches = policy.settings == cfg.shared.settings;
            nodes.insert(
                policy.id,
                Report {
                    reachable: true,
                    matches,
                    revision: Some(policy.revision),
                },
            );
        }
    }
    let consistent = nodes.values().all(|report| report.matches);
    Json(Status {
        reference: cfg.id,
        consistent,
        nodes,
    })
}
