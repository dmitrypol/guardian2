mod common;

use common::Fleet;
use serde_json::json;
use std::time::Duration;
use tokio::time::{Instant, sleep};

#[tokio::test]
async fn config_reaches_live_nodes_and_offline_nodes_catch_up_after_restart() {
    let mut fleet = Fleet::new(&["a", "a", "b", "b"], 2, 5000);
    for i in 0..4 {
        fleet.start(i).await;
    }
    let config = json!({"quorum":2,"capacity":1,"cell_capacity":{"b":2},"down_after_ms":3000});
    let reply = fleet.put(2, "/v1/config", config.clone()).await;
    assert_eq!(reply.status(), 200);
    assert_eq!(fleet.get(3, "/v1/config").await["settings"], config);

    let add = |name, port| json!({"name":name,"primary":format!("127.0.0.1:{port}")});
    let first = fleet.post(0, "/v1/servers", add("first", 60101)).await;
    assert_eq!(first.status(), 200);
    assert_eq!(
        first.json::<serde_json::Value>().await.unwrap()["cell"],
        "b"
    );
    let (left, right) = tokio::join!(
        fleet.post(1, "/v1/servers", add("second", 60102)),
        fleet.post(3, "/v1/servers", add("third", 60103))
    );
    assert!(left.status().is_success() && right.status().is_success());
    assert!(
        !fleet
            .post(1, "/v1/servers", add("overflow", 60104))
            .await
            .status()
            .is_success()
    );
    let stats = fleet.get(0, "/v1/stats").await;
    assert_eq!(stats["total_servers"], 3);
    assert_eq!(stats["cells"]["a"]["servers"], 1);
    assert_eq!(stats["cells"]["b"]["servers"], 2);

    let status = fleet.get(2, "/v1/config/status").await;
    assert_eq!(status["consistent"], true);
    assert_eq!(status["nodes"]["g3"]["matches"], true);

    fleet.stop(1);
    let update = json!({"down_after_ms":7000,"capacity":2,"quorum":2,"cell_capacity":{}});
    let pending = fleet.put(3, "/v1/config", update.clone()).await;
    assert_eq!(pending.status(), 202);
    assert_eq!(
        pending.json::<serde_json::Value>().await.unwrap()["pending"],
        json!(["g1"])
    );
    let status = fleet.get(3, "/v1/config/status").await;
    assert_eq!(status["consistent"], false);
    assert_eq!(status["nodes"]["g1"]["reachable"], false);
    fleet.start(1).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while fleet.get(1, "/v1/config").await["settings"] != update {
        assert!(
            Instant::now() < deadline,
            "missed configuration did not converge"
        );
        sleep(Duration::from_millis(60)).await;
    }
    fleet.stop(1);
    fleet.stop(0);
    fleet.start(1).await;
    assert_eq!(fleet.get(1, "/v1/config").await["settings"], update);
    assert_eq!(fleet.get(1, "/v1/stats").await["total_servers"], 3);
}
