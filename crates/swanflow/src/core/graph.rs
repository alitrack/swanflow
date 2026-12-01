use crate::nodes::NodeState;
use anyhow::{anyhow, Result};
use petgraph::stable_graph::{NodeIndex, StableGraph};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use uuid::Uuid;

/// Execution mode for a workflow node/step.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
#[derive(Default)]
pub enum StepMode {
    #[serde(rename = "sequential")]
    #[default]
    Sequential,
    #[serde(rename = "fan_out")]
    FanOut,
    #[serde(rename = "collect")]
    Collect,
    #[serde(rename = "conditional")]
    Conditional,
    #[serde(rename = "loop")]
    Loop,
}

/// Error handling mode for a workflow node/step.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
#[derive(Default)]
pub enum ErrorMode {
    #[serde(rename = "fail")]
    #[default]
    Fail,
    #[serde(rename = "skip")]
    Skip,
    #[serde(rename = "retry")]
    Retry(u32),
}

/// An instance of a node in a workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInstance {
    pub id: Uuid,
    pub type_id: String,
    pub config: JsonValue,
    pub state: NodeState,
    /// Whether this node's output should be materialized/cached.
    #[serde(default)]
    pub materialize: bool,
    /// For MetaNodes, this holds the internal subgraph.
    pub sub_workflow: Option<Box<Workflow>>,
    /// Execution mode (sequential, fan_out, collect, conditional, loop).
    #[serde(default)]
    pub mode: StepMode,
    /// Error handling mode (fail, skip, retry).
    #[serde(default)]
    pub error_mode: ErrorMode,
    /// Max retries for retry error mode.
    #[serde(default)]
    pub max_retries: u32,
    /// Loop mode: stop when output contains this string.
    #[serde(default)]
    pub until: Option<String>,
    /// Loop mode: maximum iterations.
    #[serde(default = "default_max_iterations")]
    pub max_iterations: u32,
    /// Conditional mode: string to check in previous step output.
    #[serde(default)]
    pub condition: Option<String>,
    /// Conditional mode: when expression to evaluate.
    #[serde(default)]
    pub when: Option<String>,
    /// Optional output variable name to store in workflow context.
    #[serde(default)]
    pub output_var: Option<String>,
}

fn default_max_iterations() -> u32 {
    10
}

/// A connection between two node ports.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeInstance {
    pub source_port: u32,
    pub target_port: u32,
}

/// A directed acyclic graph representing a data processing workflow.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Workflow {
    pub id: Uuid,
    pub name: String,
    /// Global context/variables available to all nodes via templating.
    #[serde(default)]
    pub context: HashMap<String, JsonValue>,
    /// Names of nodes whose materialized results should be returned when the
    /// workflow is executed as an API/MCP tool. Optional; empty = summary only.
    #[serde(default)]
    pub outputs: Vec<String>,
    /// Set by `agent analyze` to record whether the Plan→Verify→Fix loop
    /// converged. `None` (the default) = not agent-generated / unknown.
    /// Never serialized when `None`, so hand-written and legacy files keep
    /// byte-identical output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_verified: Option<bool>,
    /// The logical graph using petgraph's StableGraph.
    pub graph: StableGraph<NodeInstance, EdgeInstance>,
}

impl Default for NodeInstance {
    fn default() -> Self {
        Self {
            id: Uuid::nil(),
            type_id: String::new(),
            config: JsonValue::Null,
            state: NodeState::Unconfigured,
            materialize: false,
            sub_workflow: None,
            mode: StepMode::Sequential,
            error_mode: ErrorMode::Fail,
            max_retries: 0,
            until: None,
            max_iterations: default_max_iterations(),
            condition: None,
            when: None,
            output_var: None,
        }
    }
}

impl NodeInstance {
    /// Create a new NodeInstance with all optional fields defaulted.
    pub fn new(id: Uuid, type_id: impl Into<String>, config: JsonValue, state: NodeState) -> Self {
        Self {
            id,
            type_id: type_id.into(),
            config,
            state,
            materialize: false,
            sub_workflow: None,
            mode: StepMode::Sequential,
            error_mode: ErrorMode::Fail,
            max_retries: 0,
            until: None,
            max_iterations: default_max_iterations(),
            condition: None,
            when: None,
            output_var: None,
        }
    }

    /// Create a new NodeInstance with materialize enabled.
    pub fn with_materialize(
        id: Uuid,
        type_id: impl Into<String>,
        config: JsonValue,
        state: NodeState,
    ) -> Self {
        let mut node = Self::new(id, type_id, config, state);
        node.materialize = true;
        node
    }
}

impl Workflow {
    /// Create a new, empty workflow with a random ID.
    pub fn new(name: &str) -> Self {
        Self {
            id: Uuid::new_v4(),
            name: name.to_string(),
            context: HashMap::new(),
            outputs: Vec::new(),
            agent_verified: None,
            graph: StableGraph::new(),
        }
    }

    /// Add a node instance to the workflow.
    pub fn add_node(&mut self, node: NodeInstance) -> NodeIndex {
        self.graph.add_node(node)
    }

    /// Remove a node instance and all its connected edges.
    pub fn remove_node(&mut self, node_idx: NodeIndex) -> Option<NodeInstance> {
        self.graph.remove_node(node_idx)
    }

    /// Add an edge between two node instances.
    pub fn add_edge(
        &mut self,
        source: NodeIndex,
        target: NodeIndex,
        edge: EdgeInstance,
    ) -> Result<()> {
        let edge_idx = self.graph.add_edge(source, target, edge);
        if petgraph::algo::is_cyclic_directed(&self.graph) {
            self.graph.remove_edge(edge_idx);
            return Err(anyhow!("Adding this edge would create a cycle"));
        }
        Ok(())
    }

    /// Retrieve a node instance by its index.
    pub fn get_node(&self, node_idx: NodeIndex) -> Option<&NodeInstance> {
        self.graph.node_weight(node_idx)
    }

    /// Update a node's configuration.
    pub fn update_config(&mut self, node_idx: NodeIndex, config: JsonValue) -> Result<()> {
        if let Some(node) = self.graph.node_weight_mut(node_idx) {
            node.config = config;
            node.state = NodeState::Unconfigured;
            Ok(())
        } else {
            Err(anyhow!("Node index not found"))
        }
    }

    /// Find a node index by its UUID id.
    pub fn find_node_by_id(&self, id: &Uuid) -> Option<NodeIndex> {
        self.graph.node_indices().find(|&idx| {
            self.graph
                .node_weight(idx)
                .map(|n| n.id == *id)
                .unwrap_or(false)
        })
    }

    /// Remove the edge between two nodes (if present).
    pub fn remove_edge(&mut self, source: NodeIndex, target: NodeIndex) -> Result<()> {
        if let Some(edge_idx) = self.graph.find_edge(source, target) {
            self.graph.remove_edge(edge_idx);
            Ok(())
        } else {
            Err(anyhow!(
                "No edge between nodes {} and {}",
                source.index(),
                target.index()
            ))
        }
    }

    /// Collect all upstream node indices of `idx` (direct predecessors).
    pub fn upstream_of(&self, idx: NodeIndex) -> Vec<NodeIndex> {
        use petgraph::visit::EdgeRef as _;
        self.graph
            .edges_directed(idx, petgraph::Direction::Incoming)
            .map(|e| e.source())
            .collect()
    }

    /// Collect all downstream node indices of `idx` (direct successors).
    pub fn downstream_of(&self, idx: NodeIndex) -> Vec<NodeIndex> {
        use petgraph::visit::EdgeRef as _;
        self.graph
            .edges_directed(idx, petgraph::Direction::Outgoing)
            .map(|e| e.target())
            .collect()
    }

    /// Collect all nodes within `h` hops downstream of `idx` (BFS, exclusive
    /// of `idx` itself). Used for repair invalidation scope.
    pub fn downstream_up_to_h(&self, idx: NodeIndex, h: usize) -> Vec<NodeIndex> {
        use petgraph::visit::{VisitMap, Visitable as _};
        let mut visited = self.graph.visit_map();
        visited.visit(idx);
        let mut out = Vec::new();
        let mut frontier = vec![(idx, 0usize)];
        while let Some((cur, depth)) = frontier.pop() {
            if depth >= h {
                continue;
            }
            for nxt in self.downstream_of(cur) {
                if visited.visit(nxt) {
                    out.push(nxt);
                    frontier.push((nxt, depth + 1));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodes::NodeState;
    use serde_json::json;

    #[test]
    fn test_workflow_new() {
        let workflow = Workflow::new("Test Workflow");
        assert_eq!(workflow.name, "Test Workflow");
        assert_eq!(workflow.graph.node_count(), 0);
        assert_eq!(workflow.graph.edge_count(), 0);
    }

    #[test]
    fn test_add_node() {
        let mut workflow = Workflow::new("Test");
        let node = NodeInstance::new(
            Uuid::new_v4(),
            "test.node",
            json!({"key": "value"}),
            NodeState::Configured,
        );

        let idx = workflow.add_node(node);
        assert_eq!(workflow.graph.node_count(), 1);
        assert!(workflow.get_node(idx).is_some());
    }

    #[test]
    fn test_remove_node() {
        let mut workflow = Workflow::new("Test");
        let node = NodeInstance::new(
            Uuid::new_v4(),
            "test.node",
            json!({}),
            NodeState::Configured,
        );

        let idx = workflow.add_node(node);
        let removed = workflow.remove_node(idx);

        assert!(removed.is_some());
        assert_eq!(workflow.graph.node_count(), 0);
    }

    #[test]
    fn test_update_config() {
        let mut workflow = Workflow::new("Test");
        let node = NodeInstance::new(
            Uuid::new_v4(),
            "test.node",
            json!({}),
            NodeState::Configured,
        );

        let idx = workflow.add_node(node);
        let result = workflow.update_config(idx, json!({"new": "config"}));

        assert!(result.is_ok());
        let updated = workflow.get_node(idx).unwrap();
        assert_eq!(updated.config["new"], "config");
        assert_eq!(updated.state, NodeState::Unconfigured);
    }
}
