use anyhow::{anyhow, Result};
use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::DFSchemaRef;
use datafusion::logical_expr::LogicalPlan;
use serde::{Deserialize, Serialize};
use serde_json::json;
use serde_json::Value as JsonValue;
use std::sync::Arc;
use uuid::Uuid;

pub mod ai;
pub mod boundary;
pub mod common;
pub mod config;
pub mod connectors;
pub mod core_bridge;
pub mod extfn;
pub mod import_duckorch;
pub mod io;
pub mod luajit;
pub mod mcp;
pub mod middleware;
pub mod missing;
pub mod motherduck;
#[cfg(feature = "wasm")]
pub mod plugin_transform;
pub mod registry;
pub mod relational;
pub mod script;
pub mod sql;
pub mod sql_duckdb;
pub mod sql_lineage;
pub mod sql_lineage_columns;
pub mod sql_template;
pub mod transform;
#[cfg(feature = "wasm")]
pub mod wasm;

/// Port identification and description.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortSpec {
    pub id: u32,
    pub name: String,
    pub description: String,
}

/// Metadata and specification for a node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSpec {
    pub type_id: String,
    pub display_name: String,
    pub description: String,
    pub input_ports: Vec<PortSpec>,
    pub output_ports: Vec<PortSpec>,
    pub config_schema: JsonValue,
}

/// Execution state of a node (The "Traffic Lights").
///
/// State transitions follow a 5-stage model inspired by agent runtimes:
///   Configured → Pending → Running → Executed
///                    ↓           ↓
///                 Waiting ←──────┘ (external I/O: LLM API, Python, DB)
///                    ↓
///                Error(String)
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub enum NodeState {
    Unconfigured,
    Configured,
    /// Queued in topological order, waiting for upstream nodes to complete.
    Pending,
    /// Actively computing — DataFusion/Python/DuckDB execution in progress.
    Running,
    /// Blocked on an external resource (LLM API call, Python subprocess, remote DB).
    Waiting,
    Executed,
    Error(String),
}

/// Capability model for nodes — inspired by Nika's read-XOR-write model.
///
/// - `ReadOnly`: transforms data in-memory, no external side effects
/// - `ReadWrite`: may read from or write to external systems
/// - `WriteOnly`: sends data out (e.g. email, webhook), no output port
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub enum NodeCapability {
    ReadOnly,
    ReadWrite,
    WriteOnly,
}

/// Event emitted by a node during its lifecycle.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub enum NodeEvent {
    StateChanged {
        node_id: Uuid,
        state: NodeState,
    },
    Materialized {
        node_id: Uuid,
        table_name: String,
        parquet_path: String,
    },
    Progress {
        node_id: Uuid,
        percentage: f32,
    },
    Error {
        node_id: Uuid,
        message: String,
    },
}

/// Error classes used for deterministic routing and policy decisions.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum NodeErrorClass {
    Validation,
    Migration,
    Planning,
    Execution,
}

impl NodeErrorClass {
    pub fn is_recoverable(&self) -> bool {
        matches!(self, Self::Planning | Self::Execution)
    }
}

/// Structured node-scoped diagnostic payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeDiagnostic {
    pub node_id: Uuid,
    pub node_type: String,
    pub class: NodeErrorClass,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed_step: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remediation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<JsonValue>,
}

impl NodeDiagnostic {
    pub fn new(
        node_id: Uuid,
        node_type: impl Into<String>,
        class: NodeErrorClass,
        message: impl Into<String>,
    ) -> Self {
        Self {
            node_id,
            node_type: node_type.into(),
            class,
            message: message.into(),
            source_version: None,
            target_version: None,
            failed_step: None,
            remediation: None,
            metadata: None,
        }
    }

    pub fn with_versions(mut self, source_version: u32, target_version: u32) -> Self {
        self.source_version = Some(source_version);
        self.target_version = Some(target_version);
        self
    }

    pub fn with_failed_step(mut self, failed_step: impl Into<String>) -> Self {
        self.failed_step = Some(failed_step.into());
        self
    }

    pub fn with_remediation(mut self, remediation: impl Into<String>) -> Self {
        self.remediation = Some(remediation.into());
        self
    }

    pub fn with_metadata(mut self, metadata: JsonValue) -> Self {
        self.metadata = Some(metadata);
        self
    }

    pub fn to_event_message(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| {
            json!({
                "node_id": self.node_id,
                "node_type": self.node_type,
                "class": format!("{:?}", self.class).to_lowercase(),
                "message": self.message,
            })
            .to_string()
        })
    }
}

/// Metadata inferred before full execution.
pub struct InferredMetadata {
    pub schemas: Vec<DFSchemaRef>,
    /// Optional sample data for each output port.
    pub sample_data: Option<Vec<RecordBatch>>,
}

/// Standard Graph Data Protocol
pub struct GraphSchemas;

impl GraphSchemas {
    pub fn node_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("label", DataType::Utf8, true),
            Field::new("properties", DataType::Utf8, true), // JSON string
        ]))
    }

    pub fn edge_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Int64, false),
            Field::new("target_id", DataType::Int64, false),
            Field::new("type", DataType::Utf8, true),
            Field::new("weight", DataType::Float64, true),
        ]))
    }
}

/// The core interface for all nodes in SwanFlow.
/// Nodes implement this trait to describe their behavior and how they
/// modify the DataFusion logical plan.
#[async_trait]
pub trait NodeBehavior: Send + Sync {
    /// Returns the static specification of the node.
    fn spec(&self) -> NodeSpec;

    /// Validates the provided configuration against the node's schema.
    ///
    /// Default implementation is schema-driven: validates `config` against
    /// [`NodeSpec::config_schema`]. Nodes whose semantics cannot be expressed
    /// in JSON Schema override this method and keep hand-written logic. New
    /// nodes get schema validation for free.
    fn validate(&self, config: &JsonValue) -> Result<()> {
        let spec = self.spec();
        swanflow_core::validation::SchemaValidator::validate_single(
            &spec.type_id,
            &spec.config_schema,
            config,
        )
        .map_err(|e| anyhow::anyhow!("{e}"))
    }

    /// Current implementation version for this node.
    fn impl_version(&self) -> u32 {
        1
    }

    /// Current config schema version for this node.
    fn config_version(&self) -> u32 {
        1
    }

    /// Returns the capability model for this node.
    ///
    /// - `ReadOnly`: transforms data in-memory, no external side effects
    /// - `ReadWrite`: may read from or write to external systems
    /// - `WriteOnly`: sends data to external systems (e.g. email, webhook)
    ///
    /// Default is ReadWrite. Pure transform nodes (filter, project, aggregate)
    /// should override to ReadOnly for safety gating.
    fn capability(&self) -> NodeCapability {
        NodeCapability::ReadWrite
    }

    /// Migrate config from one schema version to the next.
    ///
    /// The default is an **error**, not an identity function. A node that raises
    /// [`config_version`](Self::config_version) without writing a migration
    /// would otherwise hand its old config straight to `validate`; if the old
    /// shape happens to validate against the new schema, the workflow computes
    /// the wrong thing and looks successful. Nodes that bump the version
    /// without changing the config's shape must override this and return the
    /// config unchanged — saying so explicitly is the point.
    fn migrate_config(
        &self,
        _config: JsonValue,
        from_version: u32,
        to_version: u32,
    ) -> Result<JsonValue> {
        if to_version != from_version + 1 {
            return Err(anyhow!(
                "Migration steps must be incremental ({} -> {})",
                from_version,
                to_version
            ));
        }
        Err(anyhow!(
            "node '{}' declares config_version={} but implements no migration {}->{}; \
             implement `migrate_config` (returning the config unchanged is a valid \
             migration if the shape did not change)",
            self.spec().type_id,
            self.config_version(),
            from_version,
            to_version
        ))
    }

    /// Build a DataFusion LogicalPlan based on input plans and configuration.
    async fn propose_plan(
        &self,
        inputs: Vec<LogicalPlan>,
        config: &JsonValue,
    ) -> Result<Vec<LogicalPlan>>;

    /// Static analysis hooks (planning-time, zero-execution). Returned
    /// strings surface as node diagnostics (visible via `swanflow inspect`
    /// and on the canvas). Default: no analysis. Implementations must be
    /// cheap and never fail planning — lineage/limits hints are advisory.
    fn analyze(&self, _config: &JsonValue) -> Vec<String> {
        Vec::new()
    }

    /// Predict the output schema(s) and optionally provide a data sample.
    async fn infer_schema(
        &self,
        input_schemas: Vec<DFSchemaRef>,
        config: &JsonValue,
    ) -> Result<InferredMetadata> {
        use datafusion::logical_expr::EmptyRelation;

        let inputs = input_schemas
            .into_iter()
            .map(|s| {
                LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: false,
                    schema: s,
                })
            })
            .collect();

        let output_plans = self.propose_plan(inputs, config).await?;
        Ok(InferredMetadata {
            schemas: output_plans
                .into_iter()
                .map(|p| p.schema().clone())
                .collect(),
            sample_data: None,
        })
    }
}

/// Typed extension of NodeBehavior with compile-time port-count guarantees.
#[async_trait]
pub trait TypedNodeBehavior: NodeBehavior {
    /// Fixed number of input ports.
    const INPUT_COUNT: usize;
    /// Fixed number of output ports.
    const OUTPUT_COUNT: usize;

    /// Validate that the actual input count matches the expected count.
    fn validate_input_count(actual: usize) -> Result<()> {
        if actual != Self::INPUT_COUNT {
            Err(anyhow!(
                "Node expects {} inputs but received {}",
                Self::INPUT_COUNT,
                actual
            ))
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod graph_schema_tests {
    use super::*;

    #[test]
    fn node_schema_has_four_columns_including_name() {
        let schema = GraphSchemas::node_schema();
        let fields: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(fields, vec!["id", "name", "label", "properties"]);
    }

    #[test]
    fn edge_schema_unchanged() {
        let schema = GraphSchemas::edge_schema();
        let fields: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(fields, vec!["source_id", "target_id", "type", "weight"]);
    }
}
