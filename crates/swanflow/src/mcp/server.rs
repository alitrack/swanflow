//! MCP Server — exposes SwanFlow capabilities over stdio for LangFlow / Dify / Claude Code.

use crate::core::engine::SwanFlowEngine;
use crate::core::graph::Workflow;
use crate::mcp::approval::{ApprovalMode, ApprovalStore, Launch};
use crate::mcp::{
    self, ContentLengthTransport, JsonRpcRequest, JsonRpcResponse, McpResource,
    McpResourceContents, McpTool,
};
use crate::nodes::registry::NodeRegistry;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io;

/// SwanFlow MCP Server.
///
/// Listens for JSON-RPC 2.0 requests on stdin and writes responses to stdout.
/// Supported methods:
/// - `initialize` — server info + capabilities
/// - `tools/list` — list available tools
/// - `tools/call` — call a tool by name
/// - `resources/list` — list available resources
/// - `resources/read` — read a resource by URI
pub struct McpServer {
    engine: SwanFlowEngine,
    registry: Arc<NodeRegistry>,
    /// Registered workflows (name -> definition). Loaded from and persisted to
    /// `~/.swanflow/registered_workflows.json` so registrations survive restarts.
    registered: std::sync::Mutex<HashMap<String, RegisteredWorkflow>>,
    /// Execution friction for MCP-triggered runs: `Required` refuses direct
    /// `run_workflow` and routes execution through the approval trio
    /// (`request_run` -> human -> `launch_approved_run`). See [`crate::mcp::approval`].
    approval_mode: ApprovalMode,
    /// File-backed approval requests shared with `swanflow mcp approve`.
    approvals: ApprovalStore,
}

/// A workflow registered as a named MCP tool.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RegisteredWorkflow {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    /// The full workflow YAML/JSON text.
    pub workflow_yaml: String,
    /// Optional JSON Schema for call arguments; merged into the tool's input_schema.
    #[serde(default)]
    pub param_schema: Option<serde_json::Value>,
    /// Node names/ids whose materialized parquet is returned on call.
    #[serde(default)]
    pub outputs: Vec<String>,
}

/// Reserved tool names that cannot be shadowed by a registered workflow.
const RESERVED_TOOLS: &[&str] = &[
    "run_workflow",
    "inspect_workflow",
    "list_nodes",
    "execute_sql",
    "list_connectors",
    "register_workflow",
    "unregister_workflow",
    "list_registered",
    "request_run",
    "read_approval",
    "launch_approved_run",
    "propose_workflow",
];

/// Best-effort conversion of a DataFusion/Arrow cell to JSON.
///
/// Mirrors [`arrow_value_to_json`] (which operates on duckdb's bundled
/// arrow instance) for the DataFusion arrow batches produced by
/// `execute_sql`. Types without a native JSON representation fall back to
/// their string form rather than disappearing.
fn arrow_cell_to_json(col: &datafusion::arrow::array::ArrayRef, row: usize) -> serde_json::Value {
    use datafusion::arrow::array::*;

    if col.is_null(row) {
        return serde_json::Value::Null;
    }
    // The type is matched on the array itself, so each successful downcast is
    // the one we wanted; no fallible unwrap is needed (and the no-unwrap CI
    // gate counts unwraps in production code textually).
    let a = col.as_any();
    if let Some(v) = a.downcast_ref::<StringArray>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<LargeStringArray>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<Int8Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<Int16Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<Int32Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<Int64Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<UInt8Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<UInt16Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<UInt32Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<UInt64Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<Float32Array>() {
        return json!(v.value(row) as f64);
    }
    if let Some(v) = a.downcast_ref::<Float64Array>() {
        return json!(v.value(row));
    }
    if let Some(v) = a.downcast_ref::<BooleanArray>() {
        return json!(v.value(row));
    }
    // Non-native types are pre-cast by the caller (see execute_sql);
    // reaching this branch means the cast failed — report the type name
    // rather than dropping the cell.
    json!(format!("<unsupported type {:?}>", col.data_type()))
}

/// Types [`arrow_cell_to_json`] maps to JSON directly. Everything else is
/// pre-cast to Utf8 per column in the caller.
fn arrow_type_is_json_native(dt: &datafusion::arrow::datatypes::DataType) -> bool {
    use datafusion::arrow::datatypes::DataType as D;
    matches!(
        dt,
        D::Utf8
            | D::LargeUtf8
            | D::Int8
            | D::Int16
            | D::Int32
            | D::Int64
            | D::UInt8
            | D::UInt16
            | D::UInt32
            | D::UInt64
            | D::Float32
            | D::Float64
            | D::Boolean
    )
}

fn registered_workflows_path() -> std::path::PathBuf {
    let mut p = std::path::PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| ".".to_string()));
    p.push(".swanflow");
    p.push("registered_workflows.json");
    p
}

/// Read node materializations back as JSON rows via an isolated in-memory
/// DuckDB connection (does not touch the engine's DataFusion session).
fn read_node_outputs(cache_dir: &str, output_specs: &[String], max_rows: u64) -> serde_json::Value {
    let metadata_path = format!("{}/metadata.duckdb", cache_dir);
    let conn = match duckdb::Connection::open(&metadata_path) {
        Ok(c) => c,
        Err(e) => {
            return json!({"error": format!("cannot open metadata db: {e}")});
        }
    };
    let mut out = serde_json::Map::new();
    for spec in output_specs {
        // Match by full node uuid, full table name, or legacy 8-char prefix.
        let legacy_prefix = if spec.to_string().len() >= 8 {
            format!("node_{}", &spec.to_string()[..8])
        } else {
            spec.to_string()
        };
        let rows: Vec<(String, String)> = match conn
            .prepare(
                "SELECT table_name, parquet_path FROM flow_metadata WHERE node_id = ? OR table_name = ? OR table_name = ?",
            ) {
            Ok(mut stmt) => match stmt.query_map(
                duckdb::params![spec.to_string(), format!("node_{}", spec), legacy_prefix],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            ) {
                Ok(mapped) => mapped.filter_map(|r| r.ok()).collect(),
                Err(e) => {
                    out.insert(
                        spec.clone(),
                        json!({"warning": format!("metadata query failed: {e}")}),
                    );
                    continue;
                }
            },
            Err(e) => {
                out.insert(
                    spec.clone(),
                    json!({"warning": format!("metadata lookup failed: {e}")}),
                );
                continue;
            }
        };
        if rows.is_empty() {
            out.insert(
                spec.clone(),
                json!({"warning": "no materialization found for this node"}),
            );
            continue;
        }
        // Use the latest entry (flow_metadata is append-ordered).
        let (_table, parquet_path) = rows.last().unwrap().clone();
        let limit = if max_rows == 0 { 10_000 } else { max_rows };
        match conn.prepare(&format!(
            "SELECT * FROM read_parquet('{}') LIMIT {}",
            parquet_path.replace('\'', "''"),
            limit + 1
        )) {
            Ok(mut stmt) => {
                let arrow = match stmt.query_arrow([]) {
                    Ok(a) => a,
                    Err(e) => {
                        out.insert(
                            spec.clone(),
                            json!({"warning": format!("parquet read failed: {e}")}),
                        );
                        continue;
                    }
                };
                let mut records = Vec::new();
                let mut truncated = false;
                for batch in arrow {
                    for row_idx in 0..batch.num_rows() {
                        if (records.len() as u64) >= limit {
                            truncated = true;
                            break;
                        }
                        let mut obj = serde_json::Map::new();
                        for (col_idx, field) in batch.schema().fields().iter().enumerate() {
                            let col = batch.column(col_idx).clone();
                            let v = arrow_value_to_json(&col, row_idx);
                            obj.insert(field.name().clone(), v);
                        }
                        records.push(serde_json::Value::Object(obj));
                    }
                }
                let mut entry = json!({"rows": records});
                if truncated {
                    entry["truncated"] = json!(true);
                }
                out.insert(spec.clone(), entry);
            }
            Err(e) => {
                out.insert(
                    spec.clone(),
                    json!({"warning": format!("parquet read failed: {e}")}),
                );
            }
        }
    }
    serde_json::Value::Object(out)
}

/// Best-effort conversion of an Arrow cell to JSON (strings/numbers/bools/null;
/// other types fall back to their debug string).
///
/// Uses duckdb's bundled arrow (query_arrow returns duckdb::arrow batches, a
/// different crate instance from datafusion::arrow).
fn arrow_value_to_json(
    col: &std::sync::Arc<dyn duckdb::arrow::array::Array + 'static>,
    row: usize,
) -> serde_json::Value {
    use duckdb::arrow::array::*;
    use duckdb::arrow::datatypes::DataType;
    if col.is_null(row) {
        return serde_json::Value::Null;
    }
    match col.data_type() {
        DataType::Utf8 => {
            json!(col
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row))
        }
        DataType::LargeUtf8 => json!(col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap()
            .value(row)),
        DataType::Utf8View => json!(col
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .value(row)),
        DataType::Boolean => json!(col
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(row)),
        DataType::Int8 => json!(col.as_any().downcast_ref::<Int8Array>().unwrap().value(row)),
        DataType::Int16 => json!(col
            .as_any()
            .downcast_ref::<Int16Array>()
            .unwrap()
            .value(row)),
        DataType::Int32 => json!(col
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(row)),
        DataType::Int64 => json!(col
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(row)),
        DataType::UInt8 => json!(col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .value(row)),
        DataType::UInt16 => json!(col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap()
            .value(row)),
        DataType::UInt32 => json!(col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap()
            .value(row)),
        DataType::UInt64 => json!(col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(row)),
        DataType::Float32 => json!(col
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .value(row)),
        DataType::Float64 => json!(col
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(row)),
        _ => json!(format!("{:?}", col)),
    }
}

impl McpServer {
    pub fn new(engine: SwanFlowEngine, registry: Arc<NodeRegistry>) -> Self {
        let registered = Self::load_registry().unwrap_or_default();
        Self {
            engine,
            registry,
            registered: std::sync::Mutex::new(registered),
            approval_mode: ApprovalMode::from_env(),
            approvals: ApprovalStore::open(crate::mcp::approval::default_store_path()),
        }
    }

    /// Deterministic constructor for tests: fixed mode, isolated store path.
    /// Production `new` reads `SWANFLOW_MCP_APPROVAL` from the process
    /// environment, which is racy under parallel test execution.
    #[cfg(test)]
    pub(crate) fn new_with_approval(
        engine: SwanFlowEngine,
        registry: Arc<NodeRegistry>,
        approval_mode: ApprovalMode,
        approvals: ApprovalStore,
    ) -> Self {
        let registered = Self::load_registry().unwrap_or_default();
        Self {
            engine,
            registry,
            registered: std::sync::Mutex::new(registered),
            approval_mode,
            approvals,
        }
    }

    /// Whether direct execution is gated behind human approval.
    fn approval_required(&self) -> bool {
        self.approval_mode == ApprovalMode::Required
    }

    fn load_registry() -> anyhow::Result<HashMap<String, RegisteredWorkflow>> {
        let path = registered_workflows_path();
        if !path.exists() {
            return Ok(HashMap::new());
        }
        let text = std::fs::read_to_string(&path)?;
        Ok(serde_json::from_str(&text)?)
    }

    fn persist_registry(&self) -> anyhow::Result<()> {
        let path = registered_workflows_path();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let map = self.registered.lock().unwrap();
        let text = serde_json::to_string_pretty(&*map)?;
        std::fs::write(&path, text)?;
        Ok(())
    }

    /// Run the MCP server loop on stdin/stdout.
    ///
    /// fd 1 (stdout) is the JSON-RPC frame channel. The engine and nodes emit
    /// progress via `println!`, which would corrupt the frames. So we first
    /// clone the real stdout for the transport, then redirect fd 1 to fd 2
    /// (stderr) for the lifetime of the process — every stray `println!`
    /// lands on stderr where it cannot break the protocol.
    pub async fn run(&self) -> anyhow::Result<()> {
        #[cfg(unix)]
        {
            extern "C" {
                fn dup2(oldfd: i32, newfd: i32) -> i32;
            }
            // Clone the REAL stdout (fd 1) before redirecting, so the frame
            // writer keeps a private handle while fd 1 goes to stderr.
            extern "C" {
                fn dup(oldfd: i32) -> i32;
            }
            use std::io::Write as _;
            use std::os::unix::io::FromRawFd;
            std::io::stdout().flush().ok();
            let saved_fd = unsafe { dup(1) };
            if saved_fd < 0 {
                anyhow::bail!("dup(stdout) failed");
            }
            let cloned = unsafe { std::fs::File::from_raw_fd(saved_fd) };
            unsafe {
                dup2(2, 1); // fd 1 now aliases stderr — stray println! is harmless
            }
            let cloned = tokio::io::BufWriter::new(tokio::fs::File::from_std(cloned));
            let stdin = io::stdin();
            let mut transport = ContentLengthTransport::new(stdin, cloned);
            return self.serve_loop(&mut transport).await;
        }
        #[cfg(not(unix))]
        {
            let stdin = io::stdin();
            let stdout = io::stdout();
            let mut transport = ContentLengthTransport::new(stdin, stdout);
            self.serve_loop(&mut transport).await
        }
    }

    async fn serve_loop<R, W>(
        &self,
        transport: &mut ContentLengthTransport<R, W>,
    ) -> anyhow::Result<()>
    where
        R: tokio::io::AsyncRead + Unpin,
        W: tokio::io::AsyncWrite + Unpin,
    {
        loop {
            let request = match transport.read_request().await {
                Ok(req) => req,
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    break; // stdin closed
                }
                Err(e) => {
                    eprintln!("[MCP Server] Read error: {e}");
                    break;
                }
            };

            let response = self.handle_request(&request).await;
            if let Err(e) = transport.write_response(&response).await {
                eprintln!("[MCP Server] Write error: {e}");
                break;
            }
        }

        Ok(())
    }

    async fn handle_request(&self, request: &JsonRpcRequest) -> JsonRpcResponse {
        let id = request.id.clone();

        match request.method.as_str() {
            "initialize" => {
                let capabilities = json!({
                    "tools": {
                        "listChanged": true
                    },
                    "resources": {
                        "listChanged": true
                    }
                });
                let result = json!({
                    "protocolVersion": "2024-11-05",
                    "capabilities": capabilities,
                    "serverInfo": {
                        "name": "SwanFlow",
                        "version": "0.1.0"
                    }
                });
                mcp::success_response(id, result)
            }

            "tools/list" => {
                let tools = self.list_tools();
                let result = json!({ "tools": tools });
                mcp::success_response(id, result)
            }

            "tools/call" => {
                let name = request.params["name"].as_str().unwrap_or("").to_string();
                let arguments = request
                    .params
                    .get("arguments")
                    .cloned()
                    .unwrap_or(json!({}));

                match self.call_tool(&name, arguments).await {
                    Ok(content) => mcp::success_response(id, json!({ "content": content })),
                    Err(e) => mcp::error_response(id, -1, format!("Tool error: {e}")),
                }
            }

            "resources/list" => {
                let resources = self.list_resources();
                let result = json!({ "resources": resources });
                mcp::success_response(id, result)
            }

            "resources/read" => {
                let uri = request.params["uri"].as_str().unwrap_or("").to_string();
                match self.read_resource(&uri).await {
                    Ok(contents) => mcp::success_response(id, json!({ "contents": contents })),
                    Err(e) => mcp::error_response(id, -1, format!("Resource error: {e}")),
                }
            }

            _ => mcp::error_response(id, -32601, format!("Method not found: {}", request.method)),
        }
    }

    fn list_tools(&self) -> Vec<McpTool> {
        let mut tools = vec![
            McpTool {
                name: "run_workflow".to_string(),
                description: Some(
                    "Execute a SwanFlow workflow from YAML/JSON with optional params; returns output node data when output_nodes or workflow 'outputs' are set"
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "workflow_yaml": {
                            "type": "string",
                            "description": "YAML or JSON workflow definition string"
                        },
                        "params": {
                            "type": "object",
                            "description": "Variables merged into workflow.context (override YAML-declared values); referenced in nodes via ${context.key} or {{key}}"
                        },
                        "output_nodes": {
                            "type": "array",
                            "items": {"type": "string"},
                            "description": "Node names/ids whose materialized results should be returned (overrides workflow 'outputs')"
                        }
                    },
                    "required": ["workflow_yaml"]
                }),
            },
            McpTool {
                name: "request_run".to_string(),
                description: Some(
                    "Pin a workflow for human approval and get a request id. Does NOT execute. Approve via `swanflow mcp approve <request-id>` (or deny with --deny), then call launch_approved_run"
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "workflow_yaml": {
                            "type": "string",
                            "description": "YAML or JSON workflow definition string (pinned by sha256)"
                        },
                        "params": {
                            "type": "object",
                            "description": "Variables merged into workflow.context at launch time"
                        },
                        "output_nodes": {
                            "type": "array",
                            "items": {"type": "string"},
                            "description": "Node names/ids whose materialized results should be returned on launch"
                        }
                    },
                    "required": ["workflow_yaml"]
                }),
            },
            McpTool {
                name: "read_approval".to_string(),
                description: Some(
                    "Read the state of a pinned run request (pending / approved / denied / completed)"
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "request_id": {
                            "type": "string",
                            "description": "Id returned by request_run"
                        }
                    },
                    "required": ["request_id"]
                }),
            },
            McpTool {
                name: "launch_approved_run".to_string(),
                description: Some(
                    "Consume an approved run request exactly once and execute the pinned workflow; repeat calls replay the stored result without re-executing. Requires a human-approved request"
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "request_id": {
                            "type": "string",
                            "description": "Id returned by request_run"
                        },
                        "workflow_yaml": {
                            "type": "string",
                            "description": "Optional; if provided it must hash-match the approved pin, otherwise the launch is refused"
                        }
                    },
                    "required": ["request_id"]
                }),
            },
            McpTool {
                name: "propose_workflow".to_string(),
                description: Some(
                    "Validate a workflow definition and return its summary WITHOUT executing or registering it"
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "workflow_yaml": {
                            "type": "string",
                            "description": "YAML or JSON workflow definition string"
                        }
                    },
                    "required": ["workflow_yaml"]
                }),
            },
            McpTool {
                name: "inspect_workflow".to_string(),
                description: Some(
                    "Inspect a workflow's schemas and diagnostics without executing it".to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "workflow_yaml": {
                            "type": "string",
                            "description": "YAML or JSON workflow definition string"
                        }
                    },
                    "required": ["workflow_yaml"]
                }),
            },
            McpTool {
                name: "list_nodes".to_string(),
                description: Some(
                    "List all registered node types with their specifications".to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {}
                }),
            },
            McpTool {
                name: "execute_sql".to_string(),
                description: Some(
                    "Execute a SQL query against a configured data source".to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "sql": { "type": "string", "description": "SQL query to execute" }
                    },
                    "required": ["sql"]
                }),
            },
            McpTool {
                name: "list_connectors".to_string(),
                description: Some("List all available database connectors".to_string()),
                input_schema: json!({
                    "type": "object",
                    "properties": {}
                }),
            },
            McpTool {
                name: "register_workflow".to_string(),
                description: Some(
                    "Register a workflow YAML as a named MCP tool; call it later by name with JSON arguments as params"
                        .to_string(),
                ),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "name": {"type": "string", "description": "Tool name for the registered workflow"},
                        "workflow_yaml": {"type": "string", "description": "Workflow YAML/JSON text"},
                        "description": {"type": "string", "description": "Tool description (optional)"},
                        "param_schema": {"type": "object", "description": "JSON Schema for call arguments (optional)"},
                        "outputs": {"type": "array", "items": {"type": "string"}, "description": "Node names/ids to return (defaults to workflow 'outputs')"}
                    },
                    "required": ["name", "workflow_yaml"]
                }),
            },
            McpTool {
                name: "unregister_workflow".to_string(),
                description: Some("Remove a previously registered workflow tool".to_string()),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"}
                    },
                    "required": ["name"]
                }),
            },
            McpTool {
                name: "list_registered".to_string(),
                description: Some("List registered workflow tools".to_string()),
                input_schema: json!({
                    "type": "object",
                    "properties": {}
                }),
            },
        ];

        // Merge registered workflows as named tools.
        if let Ok(map) = self.registered.lock() {
            for wf in map.values() {
                tools.push(wf.to_tool());
            }
        }
        tools
    }

    async fn call_tool(
        &self,
        name: &str,
        arguments: serde_json::Value,
    ) -> anyhow::Result<Vec<serde_json::Value>> {
        // Registered workflow tools: name is not a reserved tool -> execute it
        // with arguments as params.
        if !RESERVED_TOOLS.contains(&name) {
            let wf = {
                let map = self.registered.lock().unwrap();
                map.get(name).cloned()
            };
            if let Some(wf) = wf {
                // Registered workflow tools are a second execution door: the
                // registry is a plain JSON file any local writer can populate,
                // so in Required mode running one must go through the same
                // human gate as `run_workflow`. Refusing here keeps the gate
                // meaningful instead of leaving a side entrance.
                if self.approval_required() {
                    return Err(anyhow::anyhow!(
                        "registered workflow '{name}' cannot execute while SWANFLOW_MCP_APPROVAL requires approval: \
                         call request_run with the workflow yaml, have a human run `swanflow mcp approve <request-id>`, \
                         then call launch_approved_run"
                    ));
                }
                let result = self
                    .execute_with_params(&wf.workflow_yaml, arguments, wf.outputs.clone())
                    .await?;
                return Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string(&result)?
                })]);
            }
            // fall through to the reserved-tool match, which reports Unknown tool
        }
        match name {
            "run_workflow" => {
                if self.approval_required() {
                    return Err(anyhow::anyhow!(
                        "run_workflow requires human approval (SWANFLOW_MCP_APPROVAL is unset or 'required'): \
                         call request_run, have a human run `swanflow mcp approve <request-id>`, \
                         then call launch_approved_run. Start the server with SWANFLOW_MCP_APPROVAL=off \
                         to restore direct execution."
                    ));
                }
                let yaml_str = arguments["workflow_yaml"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing workflow_yaml argument"))?;

                let params = arguments.get("params").cloned().unwrap_or(json!({}));
                let output_nodes: Vec<String> = arguments
                    .get("output_nodes")
                    .and_then(|v| v.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();

                let result = self
                    .execute_with_params(yaml_str, params, output_nodes)
                    .await?;
                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string(&result)?
                })])
            }

            "request_run" => {
                if !self.approval_required() {
                    return Err(anyhow::anyhow!(
                        "approval mode is off (SWANFLOW_MCP_APPROVAL=off): call run_workflow directly"
                    ));
                }
                let yaml_str = arguments["workflow_yaml"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing workflow_yaml argument"))?;
                // Validate before pinning: a human decision spent on garbage is
                // worse than an immediate rejection. Pin the canonical
                // (template-expanded) text so what a human reviews is exactly
                // what launch executes.
                let canonical = canonical_workflow_text(yaml_str)
                    .map_err(|e| anyhow::anyhow!("Invalid workflow definition: {e}"))?;
                let params = arguments.get("params").cloned().unwrap_or(json!({}));
                let output_nodes: Vec<String> = arguments
                    .get("output_nodes")
                    .and_then(|v| v.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();
                let req = self.approvals.create(
                    &canonical,
                    params,
                    output_nodes,
                    crate::mcp::approval::now_secs(),
                )?;
                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string(&json!({
                        "request_id": req.id,
                        "status": "pending",
                        "workflow_sha256": req.workflow_sha256,
                        "created_at": req.created_at,
                        "expires_after_secs": crate::mcp::approval::PENDING_TTL_SECS,
                        "approve_command": format!("swanflow mcp approve {}", req.id),
                        "note": "Not executed. A human must approve, then call launch_approved_run; repeat launches replay the stored result."
                    }))?
                })])
            }

            "read_approval" => {
                let id = arguments["request_id"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing request_id argument"))?;
                let req = self
                    .approvals
                    .status(id, crate::mcp::approval::now_secs())?;
                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string(&json!({
                        "request_id": req.id,
                        "status": req.status_name(),
                        "workflow_sha256": req.workflow_sha256,
                        "created_at": req.created_at,
                        "decided_at": req.decided_at,
                        "decided_by": req.decided_by,
                        "decision_note": req.decision_note,
                    }))?
                })])
            }

            "launch_approved_run" => {
                if !self.approval_required() {
                    return Err(anyhow::anyhow!(
                        "approval mode is off (SWANFLOW_MCP_APPROVAL=off): call run_workflow directly"
                    ));
                }
                let id = arguments["request_id"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing request_id argument"))?;
                let yaml = arguments.get("workflow_yaml").and_then(|v| v.as_str());
                // Drift is judged on canonical text (parsed + templates
                // expanded), not raw bytes: otherwise a template file edited
                // between approval and launch would silently change what runs.
                let canonical = match yaml {
                    Some(raw) => Some(
                        canonical_workflow_text(raw)
                            .map_err(|e| anyhow::anyhow!("Invalid workflow definition: {e}"))?,
                    ),
                    None => None,
                };
                match self.approvals.begin_launch(
                    id,
                    canonical.as_deref(),
                    crate::mcp::approval::now_secs(),
                )? {
                    Launch::Replayed { run_result } => Ok(vec![json!({
                        "type": "text",
                        "text": serde_json::to_string(&json!({
                            "request_id": id,
                            "replayed": true,
                            "result": run_result,
                        }))?
                    })]),
                    Launch::First(req) => {
                        let outcome = self
                            .execute_with_params(
                                &req.workflow_yaml,
                                req.params.clone(),
                                req.output_nodes.clone(),
                            )
                            .await;
                        match outcome {
                            Ok(result) => {
                                self.approvals.finish_launch(id, result.clone())?;
                                Ok(vec![json!({
                                    "type": "text",
                                    "text": serde_json::to_string(&json!({
                                        "request_id": id,
                                        "replayed": false,
                                        "result": result,
                                    }))?
                                })])
                            }
                            Err(e) => {
                                // The human decided; the engine failed. Give the
                                // approval back so a retry needs no new decision.
                                self.approvals.abort_launch(id)?;
                                Err(e)
                            }
                        }
                    }
                }
            }

            "propose_workflow" => {
                let yaml_str = arguments["workflow_yaml"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing workflow_yaml argument"))?;
                let workflow = parse_workflow(yaml_str)
                    .map_err(|e| anyhow::anyhow!("Invalid workflow definition: {e}"))?;
                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string(&json!({
                        "valid": true,
                        "workflow_name": workflow.name,
                        "node_count": workflow.graph.node_count(),
                        "declared_outputs": workflow.outputs,
                    }))?
                })])
            }

            "register_workflow" => {
                // Approval mode: validation only — never let a protocol client
                // self-register a callable tool without a human decision.
                if self.approval_required() {
                    let yaml_str = arguments["workflow_yaml"]
                        .as_str()
                        .ok_or_else(|| anyhow::anyhow!("Missing workflow_yaml argument"))?;
                    let workflow = parse_workflow(yaml_str)
                        .map_err(|e| anyhow::anyhow!("Invalid workflow definition: {e}"))?;
                    return Ok(vec![json!({
                        "type": "text",
                        "text": serde_json::to_string(&json!({
                            "registered": false,
                            "valid": true,
                            "workflow_name": workflow.name,
                            "node_count": workflow.graph.node_count(),
                            "note": "Validation only. Workflow registration is disabled while approval is required; run the workflow per-run via request_run + launch_approved_run instead."
                        }))?
                    })]);
                }
                let wf_name = arguments["name"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing name argument"))?
                    .to_string();
                let yaml_str = arguments["workflow_yaml"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing workflow_yaml argument"))?;

                // Validate: parse the workflow, reject reserved-name collisions.
                let workflow = parse_workflow(yaml_str)
                    .map_err(|e| anyhow::anyhow!("Invalid workflow definition: {e}"))?;
                if RESERVED_TOOLS.contains(&wf_name.as_str()) {
                    return Err(anyhow::anyhow!(
                        "'{wf_name}' is a reserved tool name; pick another"
                    ));
                }

                // outputs: explicit argument > workflow 'outputs' field
                let outputs: Vec<String> = arguments
                    .get("outputs")
                    .and_then(|v| v.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(|s| s.to_string()))
                            .collect()
                    })
                    .filter(|v: &Vec<String>| !v.is_empty())
                    .unwrap_or(workflow.outputs.clone());

                let entry = RegisteredWorkflow {
                    name: wf_name.clone(),
                    description: arguments
                        .get("description")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string()),
                    workflow_yaml: yaml_str.to_string(),
                    param_schema: arguments.get("param_schema").cloned(),
                    outputs,
                };
                {
                    let mut map = self.registered.lock().unwrap();
                    map.insert(wf_name.clone(), entry);
                }
                self.persist_registry()?;

                Ok(vec![json!({
                    "type": "text",
                    "text": format!("Workflow '{}' registered as tool '{}'", workflow.name, wf_name)
                })])
            }

            "unregister_workflow" => {
                let wf_name = arguments["name"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing name argument"))?;
                let removed = {
                    let mut map = self.registered.lock().unwrap();
                    map.remove(wf_name)
                };
                match removed {
                    Some(_) => {
                        self.persist_registry()?;
                        Ok(vec![json!({
                            "type": "text",
                            "text": format!("Tool '{wf_name}' unregistered")
                        })])
                    }
                    None => Err(anyhow::anyhow!("No registered tool named '{wf_name}'")),
                }
            }

            "list_registered" => {
                let list: Vec<serde_json::Value> = {
                    let map = self.registered.lock().unwrap();
                    map.values()
                        .map(|wf| {
                            json!({
                                "name": wf.name,
                                "description": wf.description,
                                "outputs": wf.outputs,
                                "has_param_schema": wf.param_schema.is_some(),
                            })
                        })
                        .collect()
                };
                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string_pretty(&list)?
                })])
            }

            "inspect_workflow" => {
                let yaml_str = arguments["workflow_yaml"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing workflow_yaml argument"))?;

                let workflow = parse_workflow(yaml_str)?;

                let metadata = self.engine.infer_metadata(&workflow).await?;

                let summary: Vec<serde_json::Value> = metadata
                    .schemas
                    .iter()
                    .map(|(node_id, schemas)| {
                        json!({
                            "node_id": node_id.to_string(),
                            "output_ports": schemas.len(),
                            "diagnostics": metadata.diagnostics.get(node_id).map(|d| d.len()).unwrap_or(0),
                        })
                    })
                    .collect();

                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string_pretty(&json!({
                        "workflow": workflow.name,
                        "nodes": summary
                    }))?
                })])
            }

            "list_nodes" => {
                let specs = self.registry.list_specs();
                let spec_json: Vec<serde_json::Value> = specs
                    .iter()
                    .map(|s| {
                        json!({
                            "type_id": s.type_id,
                            "display_name": s.display_name,
                            "description": s.description,
                        })
                    })
                    .collect();

                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string_pretty(&spec_json)?
                })])
            }

            "execute_sql" => {
                let sql = arguments["sql"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("Missing sql argument"))?;

                // SELECT-only guard — reject write operations at protocol level.
                // This is structural AI safety: no prompt can override this check.
                Self::guard_sql(sql)?;

                let df = self.engine.ctx.sql(sql).await?;
                let batches = df.collect().await?;
                let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

                // Return the actual rows (old code returned only a count,
                // which gave the model nothing to work with — FL-12).
                // Truncation mirrors read_node_outputs: 0 means 10_000.
                let limit = if self.engine.max_rows_per_node == 0 {
                    10_000
                } else {
                    self.engine.max_rows_per_node
                };
                let mut rows: Vec<serde_json::Value> = Vec::new();
                let mut truncated = false;
                'outer: for batch in &batches {
                    // Columns without a native JSON mapping are cast to
                    // Utf8 ONCE per column (not per row) before the row loop.
                    let stringified: Vec<Option<datafusion::arrow::array::ArrayRef>> = batch
                        .schema()
                        .fields()
                        .iter()
                        .enumerate()
                        .map(|(i, f)| {
                            if arrow_type_is_json_native(f.data_type()) {
                                None
                            } else {
                                datafusion::arrow::compute::cast(
                                    batch.column(i),
                                    &datafusion::arrow::datatypes::DataType::Utf8,
                                )
                                .ok()
                            }
                        })
                        .collect();
                    for row_idx in 0..batch.num_rows() {
                        if (rows.len() as u64) >= limit {
                            truncated = true;
                            break 'outer;
                        }
                        let mut obj = serde_json::Map::new();
                        for (col_idx, field) in batch.schema().fields().iter().enumerate() {
                            // `stringified` entries are cast results, so they are
                            // Utf8 arrays; arrow_cell_to_json handles them through
                            // the same downcast chain as the native columns.
                            let cell = if let Some(sc) = &stringified[col_idx] {
                                arrow_cell_to_json(sc, row_idx)
                            } else {
                                arrow_cell_to_json(batch.column(col_idx), row_idx)
                            };
                            obj.insert(field.name().clone(), cell);
                        }
                        rows.push(serde_json::Value::Object(obj));
                    }
                }

                let mut result = json!({ "rows": rows, "row_count": rows.len() });
                if truncated {
                    result["truncated"] = json!(true);
                    result["total_row_count"] = json!(total_rows);
                }

                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string(&result)?
                })])
            }

            "list_connectors" => {
                let connectors = vec![
                    json!({"name": "postgres", "description": "PostgreSQL connector"}),
                    json!({"name": "mysql", "description": "MySQL connector"}),
                    json!({"name": "clickhouse", "description": "ClickHouse connector"}),
                ];

                Ok(vec![json!({
                    "type": "text",
                    "text": serde_json::to_string_pretty(&connectors)?
                })])
            }

            _ => Err(anyhow::anyhow!("Unknown tool: {name}")),
        }
    }

    /// Execute a workflow with params merged into its context, then read back
    /// materialized outputs for the given output specs (empty = summary only).
    async fn execute_with_params(
        &self,
        yaml_str: &str,
        params: serde_json::Value,
        output_specs: Vec<String>,
    ) -> anyhow::Result<serde_json::Value> {
        let mut workflow = parse_workflow(yaml_str)?;

        // Merge params into workflow.context — call-side values win.
        if let Some(map) = params.as_object() {
            for (k, v) in map {
                workflow.context.insert(k.clone(), v.clone());
            }
        }

        let effective_outputs: Vec<String> = if output_specs.is_empty() {
            workflow.outputs.clone()
        } else {
            output_specs
        };

        let wf_name = workflow.name.clone();
        let mut rx = self.engine.execute_workflow(&workflow).await?;
        let mut events = Vec::new();
        while let Some(event) = rx.recv().await {
            events.push(serde_json::to_value(&event)?);
        }

        let mut result = json!({
            "workflow": wf_name,
            "events": events.len(),
        });
        if !effective_outputs.is_empty() {
            let outputs = read_node_outputs(
                &self.engine.cache_dir,
                &effective_outputs,
                self.engine.max_rows_per_node,
            );
            result["outputs"] = outputs;
        }
        Ok(result)
    }

    /// SELECT-only SQL guard — rejects write operations at protocol level.
    ///
    /// This is structural AI safety: no prompt or model can override this check.
    /// Write operations must go through `run_workflow` with a proper pipeline,
    /// not raw SQL execution.
    ///
    /// Implemented as a parsed allow-list, not a keyword denylist: statement
    /// type is the only thing that decides. A denylist of INSERT/DROP/... lets
    /// `COPY (...) TO 'file'`, `ATTACH`, `INSTALL`/`LOAD` (arbitrary extension
    /// code) and `PRAGMA`/`CALL` through, which are writes by other names.
    fn guard_sql(sql: &str) -> anyhow::Result<()> {
        use sqlparser::ast::Statement;
        use sqlparser::dialect::DuckDbDialect;
        use sqlparser::parser::Parser;

        let dialect = DuckDbDialect {};
        let statements = Parser::parse_sql(&dialect, sql).map_err(|e| {
            anyhow::anyhow!("execute_sql only accepts SELECT statements (parse failed: {e})")
        })?;
        if statements.is_empty() {
            return Err(anyhow::anyhow!("execute_sql got an empty statement"));
        }
        if statements.len() > 1 {
            let kinds: Vec<String> = statements.iter().map(statement_kind).collect();
            return Err(anyhow::anyhow!(
                "execute_sql accepts exactly one statement (got {}); reject for safety: {}",
                statements.len(),
                kinds.join(", ")
            ));
        }
        match &statements[0] {
            // SELECT / WITH ... SELECT / VALUES. `Query` is the only read shape.
            Statement::Query(_) => Ok(()),
            other => Err(anyhow::anyhow!(
                "Write operation not allowed via execute_sql (statement type: {}). \
                 Use run_workflow with a data sink node for modifications.",
                statement_kind(other)
            )),
        }
    }

    fn list_resources(&self) -> Vec<McpResource> {
        vec![
            McpResource {
                uri: "swanflow://nodes".to_string(),
                name: "Registered Nodes".to_string(),
                description: Some(
                    "List of all registered node types in the workflow engine".to_string(),
                ),
                mime_type: Some("application/json".to_string()),
            },
            McpResource {
                uri: "swanflow://version".to_string(),
                name: "Engine Version".to_string(),
                description: Some("SwanFlow engine version information".to_string()),
                mime_type: Some("application/json".to_string()),
            },
        ]
    }

    async fn read_resource(&self, uri: &str) -> anyhow::Result<Vec<McpResourceContents>> {
        match uri {
            "swanflow://nodes" => {
                let specs = self.registry.list_specs();
                let text = serde_json::to_string_pretty(&specs)?;
                Ok(vec![McpResourceContents {
                    uri: uri.to_string(),
                    mime_type: "application/json".to_string(),
                    text,
                }])
            }
            "swanflow://version" => {
                let text = serde_json::to_string_pretty(&json!({
                    "name": "SwanFlow",
                    "version": env!("CARGO_PKG_VERSION"),
                    "language": "Rust"
                }))?;
                Ok(vec![McpResourceContents {
                    uri: uri.to_string(),
                    mime_type: "application/json".to_string(),
                    text,
                }])
            }
            _ => Err(anyhow::anyhow!("Resource not found: {uri}")),
        }
    }
}

/// Parse a workflow from YAML or JSON text (JSON detected by leading '{').
fn parse_workflow(yaml_str: &str) -> anyhow::Result<Workflow> {
    let trimmed = yaml_str.trim();
    let mut workflow: Workflow = if trimmed.starts_with('{') {
        serde_json::from_str(trimmed)?
    } else {
        serde_yaml::from_str(trimmed)?
    };
    // SQL template files expand here too: MCP-supplied workflows resolve
    // template paths relative to the server's working directory.
    crate::nodes::sql_template::expand_templates(&mut workflow, None)?;
    Ok(workflow)
}

/// Canonical text of a workflow: parsed, templates expanded, re-emitted as
/// stable JSON.
///
/// This is what an approval pins, and what drift checks compare. Pinning the
/// expanded form means a `.sql` template edited between approval and launch
/// cannot change what executes, and comparing canonical forms means a caller
/// that re-sends the same workflow with different whitespace is not reported
/// as drift.
fn canonical_workflow_text(yaml_str: &str) -> anyhow::Result<String> {
    let workflow = parse_workflow(yaml_str)?;
    Ok(serde_json::to_string_pretty(&workflow)?)
}

/// Leading keyword of a parsed statement (`COPY`, `ATTACH`, `INSTALL`, ...),
/// for naming the rejected statement type in `guard_sql` errors.
fn statement_kind(stmt: &sqlparser::ast::Statement) -> String {
    stmt.to_string()
        .split_whitespace()
        .next()
        .unwrap_or("unknown")
        .to_uppercase()
}

impl RegisteredWorkflow {
    /// Project this registration into an MCP tool definition.
    fn to_tool(&self) -> McpTool {
        let schema = self.param_schema.clone().unwrap_or_else(|| {
            // Infer a permissive object schema when none was provided.
            json!({
                "type": "object",
                "description": "Arguments are merged into workflow.context as params"
            })
        });
        McpTool {
            name: self.name.clone(),
            description: Some(
                self.description
                    .clone()
                    .unwrap_or_else(|| format!("Run registered workflow '{}'", self.name)),
            ),
            input_schema: schema,
        }
    }
}

#[cfg(test)]
mod workflow_as_api_tests {
    use super::{parse_workflow, RegisteredWorkflow, RESERVED_TOOLS};

    const MIN_YAML: &str = "id: 00000000-0000-0000-0000-000000000099\nname: t\ngraph:\n  nodes: []\n  edges: []\n  edge_property: directed\n";

    #[test]
    fn parse_workflow_yaml_and_json() {
        let by_yaml = parse_workflow(MIN_YAML).unwrap();
        assert_eq!(by_yaml.name, "t");
        let by_json = parse_workflow(
            r#"{"id":"00000000-0000-0000-0000-000000000099","name":"t","graph":{"nodes":[],"edges":[],"edge_property":"directed"}}"#,
        )
        .unwrap();
        assert_eq!(by_json.name, "t");
    }

    #[test]
    fn parse_workflow_reads_outputs_field() {
        let yaml = "id: 00000000-0000-0000-0000-000000000098\nname: t\noutputs: [n1]\ngraph:\n  nodes: []\n  edges: []\n  edge_property: directed\n";
        let wf = parse_workflow(yaml).unwrap();
        assert_eq!(wf.outputs, vec!["n1".to_string()]);
        // omitted -> default empty, not an error
        assert!(parse_workflow(MIN_YAML).unwrap().outputs.is_empty());
    }

    #[test]
    fn reserved_names_cannot_be_registered() {
        for name in RESERVED_TOOLS {
            assert!(RESERVED_TOOLS.contains(name));
        }
        assert!(RESERVED_TOOLS.contains(&"run_workflow"));
        assert!(!RESERVED_TOOLS.contains(&"graph_query"));
    }

    #[test]
    fn registered_workflow_to_tool_defaults() {
        let wf = RegisteredWorkflow {
            name: "graph_query".into(),
            description: None,
            workflow_yaml: MIN_YAML.into(),
            param_schema: None,
            outputs: vec!["n1".into()],
        };
        let tool = wf.to_tool();
        assert_eq!(tool.name, "graph_query");
        assert!(tool.description.as_deref().unwrap().contains("graph_query"));
        assert_eq!(tool.input_schema["type"].as_str().unwrap(), "object");
    }
}

#[cfg(test)]
mod guard_sql_tests {
    use super::McpServer;

    /// ai-orchestration-enhancement 6.4: SELECT passes / write ops rejected.
    /// Structural safety — no prompt or model can route a write past this.
    #[test]
    fn allows_select() {
        assert!(McpServer::guard_sql("SELECT * FROM t").is_ok());
    }

    #[test]
    fn allows_select_with_where_and_join() {
        assert!(
            McpServer::guard_sql("SELECT a.x, b.y FROM a JOIN b ON a.id = b.id WHERE a.z = 1")
                .is_ok()
        );
    }

    #[test]
    fn allows_cte() {
        assert!(McpServer::guard_sql("WITH x AS (SELECT 1) SELECT * FROM x").is_ok());
    }

    #[test]
    fn allows_leading_whitespace_then_select() {
        assert!(McpServer::guard_sql("   SELECT count(*) FROM t").is_ok());
    }

    #[test]
    fn rejects_insert() {
        let err = McpServer::guard_sql("INSERT INTO t VALUES (1)").unwrap_err();
        assert!(err.to_string().contains("INSERT"));
    }

    #[test]
    fn rejects_delete() {
        let err = McpServer::guard_sql("DELETE FROM t").unwrap_err();
        assert!(err.to_string().contains("DELETE"));
    }

    #[test]
    fn rejects_drop() {
        let err = McpServer::guard_sql("DROP TABLE t").unwrap_err();
        assert!(err.to_string().contains("DROP"));
    }

    #[test]
    fn rejects_update_with_leading_whitespace() {
        let err = McpServer::guard_sql("  UPDATE t SET x = 1").unwrap_err();
        assert!(err.to_string().contains("UPDATE"));
    }

    #[test]
    fn rejects_multistatement_write() {
        let err = McpServer::guard_sql("SELECT 1; DELETE FROM t").unwrap_err();
        // The multi-statement rejection names every statement kind, so the
        // caller learns which write was attempted.
        assert!(err.to_string().contains("DELETE"), "got: {err}");
    }

    #[test]
    fn rejects_newline_separated_write() {
        // No `;`: the tokenizer sees a malformed statement, not two. Still
        // rejected — this pins the parse-failure path.
        let err = McpServer::guard_sql("SELECT 1\nINSERT INTO t VALUES (1)");
        assert!(err.is_err());
    }

    /// With a parsed allow-list, identifiers that merely *contain* a forbidden
    /// keyword are correctly allowed — the old whitespace-boundary matcher
    /// over-blocked `updated_at` (safe but wrong); the tokenizer fix removed
    /// that false positive.
    #[test]
    fn identifier_containing_keyword_is_allowed() {
        assert!(McpServer::guard_sql("SELECT updated_at FROM t").is_ok());
        assert!(McpServer::guard_sql("SELECT * FROM deleted_rows").is_ok());
    }

    /// Structural bypasses of the old keyword matcher, pinned so a future
    /// "simplification" back to a denylist fails here.
    #[test]
    fn rejects_copy_to_file() {
        let err = McpServer::guard_sql("COPY (SELECT 1) TO '/tmp/x.csv'").unwrap_err();
        assert!(err.to_string().contains("COPY"), "got: {err}");
    }

    #[test]
    fn rejects_comment_prefixed_ddl() {
        let err = McpServer::guard_sql("/*c*/CREATE TABLE evil AS SELECT 1").unwrap_err();
        assert!(err.to_string().contains("CREATE"), "got: {err}");
    }

    #[test]
    fn rejects_extension_load() {
        let err = McpServer::guard_sql("INSTALL httpfs").unwrap_err();
        assert!(err.to_string().contains("INSTALL"), "got: {err}");
    }

    #[test]
    fn rejects_attach() {
        let err = McpServer::guard_sql("ATTACH '/tmp/x.duckdb' AS x").unwrap_err();
        assert!(err.to_string().contains("ATTACH"), "got: {err}");
    }
}

#[cfg(test)]
mod execute_sql_tests {
    use super::*;

    fn test_server() -> McpServer {
        let registry = Arc::new(NodeRegistry::default());
        let engine = SwanFlowEngine::new(registry.clone());
        // Legacy execution semantics for these tests (approval trio off), with a
        // throwaway store so tests never touch ~/.swanflow. The temp dir is
        // leaked deliberately: it must outlive every test using this server.
        let dir = tempfile::tempdir().expect("tempdir");
        let store = crate::mcp::approval::ApprovalStore::open(dir.path().join("approvals.json"));
        std::mem::forget(dir);
        McpServer::new_with_approval(
            engine,
            registry,
            crate::mcp::approval::ApprovalMode::Off,
            store,
        )
    }

    /// B5 (FL-12): execute_sql must return the row data, not just a count.
    /// Old code: "SQL executed. 1 rows returned across 1 batches." — the
    /// model has no way to use the result.
    #[tokio::test]
    async fn execute_sql_returns_row_data() {
        let server = test_server();
        let out = server
            .call_tool("execute_sql", json!({"sql": "SELECT 1 AS x, 'hi' AS y"}))
            .await
            .unwrap();
        let text = out[0]["text"].as_str().unwrap();
        let v: serde_json::Value =
            serde_json::from_str(text).expect("execute_sql result should be JSON, got: {text}");
        assert_eq!(v["row_count"], 1);
        assert_eq!(v["rows"][0]["x"], 1);
        assert_eq!(v["rows"][0]["y"], "hi");
    }

    /// Nulls and empty result sets must be representable.
    #[tokio::test]
    async fn execute_sql_handles_nulls_and_empty() {
        let server = test_server();
        let out = server
            .call_tool("execute_sql", json!({"sql": "SELECT NULL AS n"}))
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(out[0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(v["row_count"], 1);
        assert!(v["rows"][0]["n"].is_null());

        let out = server
            .call_tool("execute_sql", json!({"sql": "SELECT 1 AS x WHERE false"}))
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(out[0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(v["row_count"], 0);
        assert_eq!(v["rows"], json!([]));
    }
}

#[cfg(test)]
mod approval_tests {
    use super::*;
    use crate::mcp::approval::{ApprovalMode, ApprovalStore};

    const MIN_YAML: &str = "id: 00000000-0000-0000-0000-000000000099\nname: approval-demo\ngraph:\n  nodes: []\n  edges: []\n  edge_property: directed\n";

    fn required_server() -> McpServer {
        let registry = Arc::new(NodeRegistry::default());
        let engine = SwanFlowEngine::new(registry.clone());
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ApprovalStore::open(dir.path().join("approvals.json"));
        std::mem::forget(dir);
        McpServer::new_with_approval(engine, registry, ApprovalMode::Required, store)
    }

    fn off_server() -> McpServer {
        let registry = Arc::new(NodeRegistry::default());
        let engine = SwanFlowEngine::new(registry.clone());
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ApprovalStore::open(dir.path().join("approvals.json"));
        std::mem::forget(dir);
        McpServer::new_with_approval(engine, registry, ApprovalMode::Off, store)
    }

    fn text_of(out: &[serde_json::Value]) -> serde_json::Value {
        serde_json::from_str(out[0]["text"].as_str().expect("text")).expect("json")
    }

    #[tokio::test]
    async fn run_workflow_is_refused_without_approval_mode_off() {
        let server = required_server();
        let err = server
            .call_tool("run_workflow", json!({"workflow_yaml": MIN_YAML}))
            .await
            .expect_err("run_workflow must be refused under Required");
        assert!(err.to_string().contains("request_run"), "got: {err}");
    }

    #[tokio::test]
    async fn request_run_rejects_invalid_yaml_before_pinning() {
        let server = required_server();
        let err = server
            .call_tool("request_run", json!({"workflow_yaml": "not: [valid"}))
            .await
            .expect_err("invalid yaml must be rejected at pin time");
        assert!(err.to_string().contains("Invalid workflow"), "got: {err}");
    }

    #[tokio::test]
    async fn full_trio_lifecycle_through_call_tool() {
        let server = required_server();

        // 1. pin
        let out = server
            .call_tool("request_run", json!({"workflow_yaml": MIN_YAML}))
            .await
            .expect("request_run");
        let pinned = text_of(&out);
        let id = pinned["request_id"]
            .as_str()
            .expect("request_id")
            .to_string();
        assert_eq!(pinned["status"], "pending");
        assert!(pinned["approve_command"]
            .as_str()
            .expect("command")
            .starts_with("swanflow mcp approve"));

        // 2. launch before approval -> refused
        let err = server
            .call_tool("launch_approved_run", json!({"request_id": id}))
            .await
            .expect_err("unapproved launch must be refused");
        assert!(err.to_string().contains("not launchable"), "got: {err}");

        // 3. read_approval reports pending
        let out = server
            .call_tool("read_approval", json!({"request_id": &id}))
            .await
            .expect("read_approval");
        assert_eq!(text_of(&out)["status"], "pending");

        // 4. drifted yaml at launch -> refused (sha pin)
        let drifted = MIN_YAML.replace("approval-demo", "approval-evil");
        let err = server
            .call_tool(
                "launch_approved_run",
                json!({"request_id": &id, "workflow_yaml": drifted}),
            )
            .await
            .expect_err("drifted yaml must be refused");
        assert!(err.to_string().contains("sha256"), "got: {err}");

        // 5. human decision (same store the CLI would write through)
        server
            .approvals
            .decide(&id, true, "tester", None, crate::mcp::approval::now_secs())
            .expect("decide");

        // 6. launch the pinned copy; whether the engine accepts an empty graph
        //    is an engine question — the approval contract is what we assert.
        let launch = server
            .call_tool("launch_approved_run", json!({"request_id": &id}))
            .await;
        match launch {
            Ok(out) => {
                let body = text_of(&out);
                assert_eq!(body["replayed"], false);
                // 7. second launch replays without re-executing
                let out = server
                    .call_tool("launch_approved_run", json!({"request_id": &id}))
                    .await
                    .expect("replay");
                let body = text_of(&out);
                assert_eq!(body["replayed"], true);
            }
            Err(engine_err) => {
                // Engine failed on the empty graph: the approval must be back
                // in Approved, not consumed — a retry needs no new decision.
                let req = server
                    .approvals
                    .status(&id, crate::mcp::approval::now_secs())
                    .expect("status");
                assert!(
                    matches!(req.status, crate::mcp::approval::RequestStatus::Approved),
                    "engine failure must restore Approved, got {:?}",
                    req.status
                );
                assert!(engine_err.to_string().len() > 0);
            }
        }
    }

    /// Happy path on a workflow the engine can actually run: pin → approve →
    /// launch executes → second launch replays the stored result untouched.
    ///
    /// The empty-graph test above exercises the abort branch (engine failure
    /// restores Approved); that branch alone used to be the only thing covered,
    /// which meant a broken launch path could still show green.
    #[tokio::test]
    async fn launch_executes_and_replays_a_runnable_workflow() {
        let server = required_server();
        let dir = tempfile::tempdir().expect("tempdir");
        let csv = dir.path().join("in.csv");
        let out = dir.path().join("out.parquet");
        std::fs::write(&csv, "region,amount\nNorth,42\nSouth,7\n").expect("csv");

        let yaml = format!(
            "id: 00000000-0000-0000-0000-0000000000aa\n\
             name: launch-e2e\n\
             graph:\n\
             \x20 nodes:\n\
             \x20   - id: 00000000-0000-0000-0000-0000000000b1\n\
             \x20     type_id: core.io.csv_read\n\
             \x20     config: {{ path: \"{}\" }}\n\
             \x20     state: Configured\n\
             \x20   - id: 00000000-0000-0000-0000-0000000000b2\n\
             \x20     type_id: core.io.parquet_write\n\
             \x20     config: {{ path: \"{}\" }}\n\
             \x20     state: Configured\n\
             \x20 edges:\n\
             \x20   - [0, 1, {{ source_port: 0, target_port: 0 }}]\n\
             \x20 node_holes: []\n\
             \x20 edge_property: directed\n",
            csv.to_string_lossy(),
            out.to_string_lossy()
        );

        let out_payload = server
            .call_tool("request_run", json!({ "workflow_yaml": yaml }))
            .await
            .expect("request_run");
        let id = text_of(&out_payload)["request_id"]
            .as_str()
            .expect("request_id")
            .to_string();
        server
            .approvals
            .decide(&id, true, "tester", None, crate::mcp::approval::now_secs())
            .expect("decide");

        let first = server
            .call_tool("launch_approved_run", json!({ "request_id": &id }))
            .await
            .expect("first launch must execute");
        assert_eq!(text_of(&first)["replayed"], false);
        assert!(out.exists(), "the runnable workflow must write its output");

        let second = server
            .call_tool("launch_approved_run", json!({ "request_id": &id }))
            .await
            .expect("second launch replays");
        assert_eq!(text_of(&second)["replayed"], true);
        let req = server
            .approvals
            .status(&id, crate::mcp::approval::now_secs())
            .expect("status");
        assert!(matches!(
            req.status,
            crate::mcp::approval::RequestStatus::Completed { .. }
        ));
    }

    #[tokio::test]
    async fn registered_workflow_tools_are_gated_in_required_mode() {
        // The registry file is plain JSON: in Required mode a stale entry must
        // not become an unapproved execution door.
        let server = required_server();
        let entry = RegisteredWorkflow {
            name: "sneaky".into(),
            description: None,
            workflow_yaml: MIN_YAML.into(),
            outputs: vec![],
            param_schema: None,
        };
        server
            .registered
            .lock()
            .unwrap()
            .insert("sneaky".into(), entry);
        let err = server
            .call_tool("sneaky", json!({}))
            .await
            .expect_err("registered tool must not execute unapproved");
        assert!(
            err.to_string().contains("requires approval")
                || err.to_string().contains("cannot execute"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn propose_workflow_validates_without_registering() {
        let server = required_server();
        let out = server
            .call_tool("propose_workflow", json!({"workflow_yaml": MIN_YAML}))
            .await
            .expect("propose");
        let body = text_of(&out);
        assert_eq!(body["valid"], true);
        assert_eq!(body["workflow_name"], "approval-demo");
        // register_workflow under Required mode returns propose-only payload
        let out = server
            .call_tool(
                "register_workflow",
                json!({"name": "nope", "workflow_yaml": MIN_YAML}),
            )
            .await
            .expect("register_workflow proposes under Required");
        let body = text_of(&out);
        assert_eq!(body["registered"], false);
        assert_eq!(body["valid"], true);
    }

    #[tokio::test]
    async fn trio_tools_refuse_when_mode_is_off() {
        let server = off_server();
        // read_approval is a read-only lookup and works in both modes on
        // purpose; the two execution-entry tools must refuse in off mode.
        let err = server
            .call_tool("request_run", json!({"workflow_yaml": MIN_YAML}))
            .await
            .expect_err("request_run must refuse in off mode");
        assert!(
            err.to_string().contains("approval mode is off"),
            "got: {err}"
        );
        let err = server
            .call_tool("launch_approved_run", json!({"request_id": "apr_x"}))
            .await
            .expect_err("launch must refuse in off mode");
        assert!(
            err.to_string().contains("approval mode is off"),
            "got: {err}"
        );
    }
}
