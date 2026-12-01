pub mod adapter;
pub mod agent;
pub mod core;
pub mod deploy;
pub mod docs_portal;
pub mod hotl;
pub mod mcp;
pub mod nodes;

/// Load a workflow from a YAML/JSON file (shared by the CLI and the
/// daemon's automation sensor registration).
pub fn load_workflow_file(path: &std::path::Path) -> anyhow::Result<core::graph::Workflow> {
    let extension = path
        .extension()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow::anyhow!("File must have .yaml or .json extension"))?;
    let content = std::fs::read_to_string(path)?;
    let mut workflow: core::graph::Workflow = if extension == "yaml" || extension == "yml" {
        serde_yaml::from_str(&content)?
    } else {
        serde_json::from_str(&content)?
    };
    // SQL template files (`core.template.sql` nodes) expand into real
    // core.sql.duckdb nodes here — the single choke point every CLI entry
    // goes through. Relative template paths resolve against the workflow
    // file's directory.
    let base_dir = path.parent().map(|p| p.to_path_buf());
    nodes::sql_template::expand_templates(&mut workflow, base_dir.as_deref())?;
    Ok(workflow)
}

// Python wheel bindings — only compiled with feature "python", keeping the
// default build free of any libpython linkage.
#[cfg(feature = "python")]
pub mod py;

#[cfg(feature = "python")]
use pyo3::prelude::*;

// ---------------------------------------------------------------------------
// PyO3 module entry point — the Python package is named "swanflow"
// (wheel builds must pass --features python)
// ---------------------------------------------------------------------------

/// SwanFlow: High-performance Rust-native Data Science Engine.
///
/// Usage:
///   import swanflow
///   wf = swanflow.Workflow.from_file("my_workflow.yaml")
///   engine = swanflow.SwanFlowEngine()
///   events = engine.run(wf)
#[cfg(feature = "python")]
#[pymodule]
fn swanflow(module: &Bound<'_, PyModule>) -> PyResult<()> {
    py::register(module)
}
