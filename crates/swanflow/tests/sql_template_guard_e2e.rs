//! End-to-end guard semantics for `core.template.sql`.
//!
//! The unit tests only inspect generated SQL as text. This test runs the whole
//! chain through the engine — `csv_read -> template -> parquet_write` — so the
//! contract that actually matters is pinned: clean rows flow through the guard
//! unchanged, and a failing data test aborts the run instead of silently
//! passing (Duckpad's comma-join guard did exactly that).
use std::sync::Arc;

use serde_json::json;
use swanflow::core::engine::SwanFlowEngine;
use swanflow::core::graph::{EdgeInstance, NodeInstance, Workflow};
use swanflow::nodes::registry::NodeRegistry;
use swanflow::nodes::{NodeEvent, NodeState};
use uuid::Uuid;

fn node(id: Uuid, type_id: &str, config: serde_json::Value) -> NodeInstance {
    NodeInstance {
        id,
        type_id: type_id.into(),
        config,
        state: NodeState::Configured,
        ..Default::default()
    }
}

async fn drain(mut rx: tokio::sync::mpsc::UnboundedReceiver<NodeEvent>) -> Vec<NodeEvent> {
    let mut events = Vec::new();
    while let Some(evt) = rx.recv().await {
        events.push(evt);
    }
    events
}

fn errors(events: &[NodeEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            NodeEvent::Error { message, .. } => Some(message.clone()),
            _ => None,
        })
        .collect()
}

const TEMPLATE: &str = "-- @label Region revenue\n\
-- @input orders\n\
-- @param dimension: column(orders)\n\
-- @param minimum: number = 0\n\
-- @test revenue_is_positive: SELECT * FROM {{ result }} WHERE revenue <= 0\n\
SELECT {{ dimension }}, SUM(amount) AS revenue FROM {{ orders }} WHERE amount >= {{ minimum }} GROUP BY ALL\n";

fn build_workflow(dir: &std::path::Path) -> Workflow {
    let mut wf = Workflow::new("guard-e2e");
    let csv = Uuid::new_v5(&Uuid::NAMESPACE_OID, b"guard-e2e-csv");
    let tpl = Uuid::new_v5(&Uuid::NAMESPACE_OID, b"guard-e2e-tpl");
    let out = Uuid::new_v5(&Uuid::NAMESPACE_OID, b"guard-e2e-out");

    let csv_idx = wf.graph.add_node(node(
        csv,
        "core.io.csv_read",
        json!({ "path": dir.join("orders.csv").to_string_lossy() }),
    ));
    let tpl_idx = wf.graph.add_node(node(
        tpl,
        "core.template.sql",
        json!({
            "template": dir.join("revenue.sql").to_string_lossy(),
            "params": { "dimension": "region", "minimum": 0 }
        }),
    ));
    let out_idx = wf.graph.add_node(node(
        out,
        "core.io.parquet_write",
        json!({ "path": dir.join("out.parquet").to_string_lossy() }),
    ));
    for (a, b) in [(csv_idx, tpl_idx), (tpl_idx, out_idx)] {
        wf.graph.add_edge(
            a,
            b,
            EdgeInstance {
                source_port: 0,
                target_port: 0,
            },
        );
    }
    swanflow::nodes::sql_template::expand_templates(&mut wf, Some(dir)).expect("expand");
    wf
}

async fn run(dir: &std::path::Path) -> (Vec<String>, bool) {
    let engine = SwanFlowEngine::with_cache_dir(
        Arc::new(NodeRegistry::default()),
        dir.join("cache").to_string_lossy().to_string(),
    );
    let mut wf = build_workflow(dir);
    let rx = engine
        .execute_workflow(&mut wf)
        .await
        .expect("execute_workflow");
    let events = drain(rx).await;
    let errs = errors(&events);
    let produced = dir.join("out.parquet").exists();
    (errs, produced)
}

#[tokio::test]
async fn clean_rows_pass_through_the_guard() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join("orders.csv"),
        "region,amount\nNorth,42\nSouth,7\n",
    )
    .expect("csv");
    std::fs::write(dir.path().join("revenue.sql"), TEMPLATE).expect("template");

    let (errs, produced) = run(dir.path()).await;
    assert!(errs.is_empty(), "clean data must not error, got: {errs:?}");
    assert!(produced, "clean data must produce the output file");
}

#[tokio::test]
async fn failing_data_test_blocks_the_run() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Every row nets to zero revenue, so the data test must fire.
    std::fs::write(
        dir.path().join("orders.csv"),
        "region,amount\nNorth,0\nNorth,-5\n",
    )
    .expect("csv");
    std::fs::write(dir.path().join("revenue.sql"), TEMPLATE).expect("template");

    let (errs, produced) = run(dir.path()).await;
    let joined = errs.join(" | ");
    assert!(
        joined.contains("data test revenue_is_positive failed"),
        "guard must fail the run with the test name, got: {joined:?}"
    );
    assert!(
        !produced,
        "a blocked run must not leave an output file behind"
    );
}
