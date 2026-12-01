//! SQL template files as first-class nodes (Duckpad-inspired contract).
//!
//! A `.sql` file with `-- @` directive headers becomes a real pipeline node
//! without touching the registry: expansion rewrites the workflow graph into
//! a `core.sql.duckdb` main node plus one guard node per data test. The guard
//! query returns one row on success and raises through DuckDB's `error()`
//! when the test SELECT yields bad rows — so a failing data test fails the
//! run before anything downstream consumes the result.
//!
//! Directives (contiguous `-- @` lines at the top of the file):
//!
//! ```text
//! -- @label Revenue breakdown
//! -- @description Total revenue per value of the chosen column.
//! -- @input orders                      (exactly one input in v1)
//! -- @param dimension: column(orders)   (identifier; required if no default)
//! -- @param minimum: number = 100
//! -- @test revenue_is_positive: SELECT * FROM {{ result }} WHERE revenue <= 0
//! SELECT {{ dimension }}, SUM(amount) AS revenue
//! FROM {{ orders }}
//! WHERE amount >= {{ minimum }}
//! GROUP BY ALL
//! ```
//!
//! Substitution contract:
//! - `{{ <input name> }}` in the body → `"input_0"` (the materialized temp
//!   table `core.sql.duckdb` builds from port 0);
//! - `{{ result }}` in a test → `"input_0"` of the guard (the main node's
//!   output);
//! - `{{ <param> }}` stays in the query and is resolved by the engine's
//!   context templating (`{{key}}` → raw value; identifiers/numbers pass
//!   through, string literals must carry their own quotes).
//!
//! Param precedence: template default < node config `params` < call-side
//! params (MCP `params` / workflow context already in the yaml).
//!
//! Expansion is idempotent: template node ids are UUIDv5 over the template
//! path + role, so re-expanding the same file produces the same graph.

use crate::core::graph::{EdgeInstance, NodeInstance, Workflow};
use crate::nodes::NodeState;
use anyhow::{anyhow, Result};
use serde_json::json;
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use uuid::Uuid;

/// Node type id that triggers expansion. Not a registered node: expansion
/// must run before execution (wired into `load_workflow_file` and the MCP
/// `parse_workflow`), and an unexpanded template node fails fast with an
/// "unknown node type" error — never a silent pass-through.
pub const TEMPLATE_TYPE_ID: &str = "core.template.sql";

/// Deterministic namespace for template node ids ("swanflow" v5, import_duckorch precedent).
const NAMESPACE: Uuid = Uuid::from_u128(0x7377616e_666c6f77_746d706c_00000001);

#[derive(Debug, Clone, PartialEq)]
pub enum ParamKind {
    /// SQL identifier substituted raw (`SELECT {{ col }}`).
    Column,
    /// Numeric literal.
    Number,
    /// String literal; the template author places quotes in the SQL.
    Str,
    /// Raw expression substituted verbatim.
    Expression,
}

impl ParamKind {
    fn parse(spec: &str) -> Result<Self> {
        match spec.trim() {
            "number" => Ok(ParamKind::Number),
            "string" => Ok(ParamKind::Str),
            "expression" => Ok(ParamKind::Expression),
            other => {
                if let Some(inner) = other
                    .strip_prefix("column(")
                    .and_then(|s| s.strip_suffix(')'))
                {
                    if inner.trim().is_empty() {
                        return Err(anyhow!("column() needs an input name"));
                    }
                    return Ok(ParamKind::Column);
                }
                Err(anyhow!(
                    "unknown param type '{other}' (use number|string|expression|column(<input>))"
                ))
            }
        }
    }

    fn validate_value(&self, name: &str, value: &JsonValue) -> Result<()> {
        match self {
            ParamKind::Number => {
                if !value.is_number() {
                    return Err(anyhow!("param '{name}' is number, got {value}"));
                }
            }
            ParamKind::Str | ParamKind::Column | ParamKind::Expression => {
                if !value.is_string() {
                    return Err(anyhow!("param '{name}' expects a string, got {value}"));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct TemplateParam {
    pub name: String,
    pub kind: ParamKind,
    pub default: Option<JsonValue>,
}

#[derive(Debug, Clone)]
pub struct TemplateTest {
    pub name: String,
    pub sql: String,
}

#[derive(Debug, Clone, Default)]
pub struct SqlTemplate {
    pub label: Option<String>,
    pub description: Option<String>,
    pub inputs: Vec<String>,
    pub params: Vec<TemplateParam>,
    pub tests: Vec<TemplateTest>,
    pub body: String,
    /// Directives we recognized the marker of but do not support yet
    /// (import_duckorch precedent: report, never silently drop).
    pub skipped: Vec<String>,
}

/// Parse a template file's text into directives + body.
pub fn parse_template(text: &str) -> Result<SqlTemplate> {
    let mut tpl = SqlTemplate::default();
    let mut body_start = text.len();
    let mut param_names: Vec<String> = Vec::new();
    let mut seen_input = false;
    let mut offset = 0usize;

    // Directives are a contiguous header block. The first non-empty,
    // non-directive line starts the SQL body; subsequent `-- @` text is SQL,
    // not metadata. split_inclusive preserves CRLF byte widths for slicing.
    for (lineno, raw) in text.split_inclusive('\n').enumerate() {
        let line = raw.trim_end_matches(['\r', '\n']);
        let trimmed = line.trim();
        let directive = trimmed
            .strip_prefix("--")
            .map(|s| s.trim())
            .filter(|s| s.starts_with('@'));
        let Some(directive) = directive else {
            if !trimmed.is_empty() {
                body_start = offset;
                break;
            }
            offset += raw.len();
            body_start = offset;
            continue;
        };
        body_start = offset + raw.len();
        let rest = directive[1..].trim();
        let (keyword, arg) = match rest.split_once([' ', ':']) {
            Some((k, a)) => (k, a.trim()),
            None => (rest, ""),
        };
        match keyword {
            "label" => tpl.label = Some(arg.to_string()),
            "description" => tpl.description = Some(arg.to_string()),
            "input" => {
                if seen_input {
                    return Err(anyhow!(
                        "line {}: only one @input is supported (core.sql.duckdb has a single input port)",
                        lineno + 1
                    ));
                }
                if arg.is_empty() {
                    return Err(anyhow!("line {}: @input needs a name", lineno + 1));
                }
                tpl.inputs.push(arg.to_string());
                seen_input = true;
            }
            "param" => {
                let (name_spec, default) = match arg.split_once('=') {
                    Some((n, d)) => (n.trim(), Some(d.trim().to_string())),
                    None => (arg, None),
                };
                let (name, kind_spec) = name_spec
                    .split_once(':')
                    .map(|(n, k)| (n.trim(), k.trim()))
                    .ok_or_else(|| anyhow!("line {}: @param needs 'name: type'", lineno + 1))?;
                let kind = ParamKind::parse(kind_spec)?;
                let default = match default {
                    Some(d) => {
                        let value: JsonValue =
                            serde_json::from_str(&d).unwrap_or(JsonValue::String(d.clone()));
                        kind.validate_value(name, &value)?;
                        Some(value)
                    }
                    None => None,
                };
                if param_names.contains(&name.to_string()) {
                    return Err(anyhow!("line {}: duplicate @param '{name}'", lineno + 1));
                }
                param_names.push(name.to_string());
                tpl.params.push(TemplateParam {
                    name: name.to_string(),
                    kind,
                    default,
                });
            }
            "test" => {
                let (name, inline) = match arg.split_once(':') {
                    Some((n, s)) => (n.trim(), s.trim().to_string()),
                    None => (arg, String::new()),
                };
                if name.is_empty() {
                    return Err(anyhow!("line {}: @test needs a name", lineno + 1));
                }
                if inline.is_empty() {
                    return Err(anyhow!(
                        "line {}: @test needs inline SQL ('@test name: SELECT ...'); multi-line tests are not supported yet",
                        lineno + 1
                    ));
                }
                tpl.tests.push(TemplateTest {
                    name: name.to_string(),
                    sql: inline,
                });
            }
            other => tpl.skipped.push(format!("@{other}")),
        }
        offset += raw.len();
    }

    if body_start >= text.len() {
        return Err(anyhow!(
            "template has no SQL body after the directive header"
        ));
    }
    tpl.body = text[body_start..].trim().to_string();
    if tpl.body.is_empty() {
        return Err(anyhow!(
            "template has no SQL body after the directive header"
        ));
    }
    if tpl.inputs.is_empty() {
        return Err(anyhow!("template needs exactly one @input directive"));
    }
    Ok(tpl)
}

/// Resolve the template file path: absolute as-is, else against `base_dir`
/// (the workflow file's directory when known), else CWD.
fn resolve_path(spec: &str, base_dir: Option<&Path>) -> Result<PathBuf> {
    let p = Path::new(spec);
    if p.is_absolute() {
        return Ok(p.to_path_buf());
    }
    if let Some(base) = base_dir {
        let joined = base.join(p);
        if joined.exists() {
            return Ok(joined);
        }
    }
    Ok(p.to_path_buf())
}

/// Replace `{{ name }}` (any whitespace inside the braces) with `replacement`.
fn substitute(text: &str, name: &str, replacement: &str) -> String {
    let needle = format!("{{{{{}{}}}}}", name, "}}");
    // tolerate inner whitespace: {{ name }}
    let loose = format!("{{{{ {} }}}}", name);
    text.replace(&needle, replacement)
        .replace(&loose, replacement)
}

/// Expand every `core.template.sql` node in the workflow. `base_dir` is the
/// workflow file's directory when the workflow was loaded from a file.
pub fn expand_templates(wf: &mut Workflow, base_dir: Option<&Path>) -> Result<()> {
    let template_indices: Vec<_> = wf
        .graph
        .node_indices()
        .filter(|idx| {
            wf.graph
                .node_weight(*idx)
                .map(|n| n.type_id == TEMPLATE_TYPE_ID)
                .unwrap_or(false)
        })
        .collect();
    for idx in template_indices {
        let node = wf
            .graph
            .node_weight(idx)
            .cloned()
            .ok_or_else(|| anyhow!("template node vanished"))?;
        let cfg = node
            .config
            .as_object()
            .ok_or_else(|| anyhow!("template node '{}' config must be an object", node.id))?;
        let spec = cfg
            .get("template")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("template node '{}' needs config.template", node.id))?;
        let path = resolve_path(spec, base_dir)?;
        let text = std::fs::read_to_string(&path).map_err(|e| {
            anyhow!(
                "template '{}' node '{}': cannot read {}: {e}",
                spec,
                node.id,
                path.display()
            )
        })?;
        let tpl = parse_template(&text)?;

        // Param resolution: template defaults (if absent in context) < node
        // config `params` (authoritative) < call-side params (merged later).
        let mut resolved: HashMap<String, JsonValue> = HashMap::new();
        for p in &tpl.params {
            if let Some(d) = &p.default {
                resolved.insert(p.name.clone(), d.clone());
            }
        }
        if let Some(overrides) = cfg.get("params").and_then(|v| v.as_object()) {
            for (k, v) in overrides {
                let kind = tpl
                    .params
                    .iter()
                    .find(|p| &p.name == k)
                    .map(|p| p.kind.clone())
                    .ok_or_else(|| anyhow!("template '{}' has no @param '{k}'", spec))?;
                kind.validate_value(k, v)?;
                resolved.insert(k.clone(), v.clone());
            }
        }
        for p in &tpl.params {
            match resolved.get(&p.name) {
                Some(v) => {
                    wf.context.insert(p.name.clone(), v.clone());
                }
                None => {
                    if !wf.context.contains_key(&p.name) {
                        return Err(anyhow!(
                            "template '{}': @param '{}' has no default and no value provided",
                            spec,
                            p.name
                        ));
                    }
                }
            }
        }

        // Main node: rewrite {{ input_name }} -> "input_0".
        let input_name = &tpl.inputs[0];
        let mut main_query = substitute(&tpl.body, input_name, "\"input_0\"");
        // Engine mustache intentionally accepts only {{key}} (no inner
        // whitespace). Normalize the friendlier {{ key }} form in templates.
        for p in &tpl.params {
            main_query = substitute(&main_query, &p.name, &format!("{{{{{}}}}}", p.name));
        }
        let main_id = Uuid::new_v5(&NAMESPACE, format!("{spec}#main").as_bytes());
        let main = NodeInstance {
            id: main_id,
            type_id: "core.sql.duckdb".to_string(),
            config: json!({ "query": main_query }),
            state: NodeState::Configured,
            ..Default::default()
        };

        // Retarget the template node's incoming edges: upstream -> main.
        // (Outgoing edges attach to the guard chain tail below.)
        use petgraph::visit::EdgeRef as _;
        let incoming: Vec<_> = wf
            .graph
            .edges_directed(idx, petgraph::Direction::Incoming)
            .map(|e| (e.source(), e.weight().clone()))
            .collect();
        let main_idx = wf.graph.add_node(main);
        for (src, edge) in incoming {
            wf.graph.add_edge(src, main_idx, edge);
        }

        // Guard node per data test: a PASS-THROUGH gate. When the test SELECT
        // yields no rows the guard emits the main node's rows unchanged, so
        // downstream consumers read the real data through the guard; when it
        // yields bad rows, DuckDB's error() raises and the whole downstream
        // chain fails — "failing rows block the result" (Duckpad semantics).
        // Downstream edges therefore attach to the LAST guard, not to main.
        let mut prev_idx = main_idx;
        for test in &tpl.tests {
            let guard_id =
                Uuid::new_v5(&NAMESPACE, format!("{spec}#test:{}", test.name).as_bytes());
            let test_sql = substitute(&test.sql, "result", "\"input_0\"");
            let guard_query = format!(
                "SELECT __src.* FROM \"input_0\" AS __src \
                 WHERE (SELECT CASE WHEN COUNT(*) = 0 THEN 1 \
                  ELSE error('{}: data test {} failed: ' || COUNT(*) || ' bad row(s)') END \
                  FROM ({}) AS __test_rows) = 1",
                tpl.label.as_deref().unwrap_or(spec),
                test.name,
                test_sql
            );
            let guard = NodeInstance {
                id: guard_id,
                type_id: "core.sql.duckdb".to_string(),
                config: json!({ "query": guard_query }),
                state: NodeState::Configured,
                ..Default::default()
            };
            let guard_idx = wf.graph.add_node(guard);
            wf.graph.add_edge(
                prev_idx,
                guard_idx,
                EdgeInstance {
                    source_port: 0,
                    target_port: 0,
                },
            );
            prev_idx = guard_idx;
        }

        // Template node's outgoing edges attach to the chain tail: the last
        // guard when tests exist (downstream is blocked by a failing test),
        // otherwise main itself.
        let outgoing: Vec<_> = wf
            .graph
            .edges_directed(idx, petgraph::Direction::Outgoing)
            .map(|e| (e.target(), e.weight().clone()))
            .collect();
        for (dst, edge) in outgoing {
            wf.graph.add_edge(prev_idx, dst, edge);
        }

        wf.graph.remove_node(idx);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TPL: &str = r#"-- @label Revenue breakdown
-- @description Total revenue per region.
-- @input orders
-- @param dimension: column(orders)
-- @param minimum: number = 100
-- @test revenue_is_positive: SELECT * FROM {{ result }} WHERE revenue <= 0
SELECT {{ dimension }}, SUM(amount) AS revenue
FROM {{ orders }}
WHERE amount >= {{ minimum }}
GROUP BY ALL
"#;

    fn workflow_with_template(config: JsonValue) -> Workflow {
        let mut wf = Workflow::default();
        wf.id = Uuid::new_v4();
        wf.name = "tpl-test".into();
        let upstream = NodeInstance {
            id: Uuid::new_v5(&NAMESPACE, b"test-upstream"),
            type_id: "core.io.csv_read".into(),
            config: json!({ "path": "in.csv" }),
            state: NodeState::Configured,
            ..Default::default()
        };
        let tpl_node = NodeInstance {
            id: Uuid::new_v4(),
            type_id: TEMPLATE_TYPE_ID.into(),
            config,
            state: NodeState::Configured,
            ..Default::default()
        };
        let up = wf.graph.add_node(upstream);
        let tn = wf.graph.add_node(tpl_node);
        wf.graph.add_edge(
            up,
            tn,
            EdgeInstance {
                source_port: 0,
                target_port: 0,
            },
        );
        wf
    }

    fn template_dir() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("revenue.sql");
        std::fs::write(&path, TPL).expect("write template");
        (dir, path)
    }

    #[test]
    fn parse_directives_full_set() {
        let tpl = parse_template(TPL).expect("parse");
        assert_eq!(tpl.label.as_deref(), Some("Revenue breakdown"));
        assert_eq!(tpl.inputs, vec!["orders"]);
        assert_eq!(tpl.params.len(), 2);
        assert_eq!(tpl.params[0].name, "dimension");
        assert_eq!(tpl.params[0].kind, ParamKind::Column);
        assert!(tpl.params[0].default.is_none(), "column has no default");
        assert_eq!(tpl.params[1].default, Some(json!(100)));
        assert_eq!(tpl.tests.len(), 1);
        assert_eq!(tpl.tests[0].name, "revenue_is_positive");
        assert!(tpl.tests[0].sql.contains("{{ result }}"));
        // body starts after the header; contains the main query only
        assert!(tpl.body.starts_with("SELECT"));
        assert!(!tpl.body.contains("@label"));
        assert!(tpl.skipped.is_empty());
    }

    #[test]
    fn parse_rejects_two_inputs_and_duplicate_params() {
        let two_inputs = TPL.replace("-- @input orders", "-- @input orders\n-- @input fees");
        assert!(parse_template(&two_inputs).is_err());
        let dup = TPL.replace(
            "-- @param minimum: number = 100",
            "-- @param minimum: number = 100\n-- @param minimum: number = 5",
        );
        assert!(parse_template(&dup).is_err());
    }

    #[test]
    fn parse_rejects_multiline_test_and_unknown_kind() {
        let broken = TPL.replace(
            "-- @test revenue_is_positive: SELECT * FROM {{ result }} WHERE revenue <= 0",
            "-- @test revenue_is_positive",
        );
        assert!(parse_template(&broken).is_err());
        let bad_kind = TPL.replace("column(orders)", "vector(orders)");
        assert!(parse_template(&bad_kind).is_err());
    }

    #[test]
    fn expand_rewrites_graph_and_context() {
        let (dir, _path) = template_dir();
        let mut wf = workflow_with_template(json!({
            "template": "revenue.sql",
            "params": { "dimension": "region" }
        }));
        expand_templates(&mut wf, Some(dir.path())).expect("expand");

        // template node gone; main + guard present; upstream edge retargeted
        let type_ids: Vec<&str> = wf
            .graph
            .node_indices()
            .map(|i| wf.graph.node_weight(i).expect("node").type_id.as_str())
            .collect();
        assert!(!type_ids.contains(&TEMPLATE_TYPE_ID));
        assert_eq!(
            type_ids.iter().filter(|t| **t == "core.sql.duckdb").count(),
            2
        );

        let main_query = wf
            .graph
            .node_indices()
            .filter_map(|i| wf.graph.node_weight(i))
            .find(|n| n.type_id == "core.sql.duckdb" && !n.config.to_string().contains("error("))
            .map(|n| n.config["query"].as_str().expect("query").to_string())
            .expect("main node");
        assert!(main_query.contains("\"input_0\""), "got: {main_query}");
        assert!(
            main_query.contains("{{dimension}}"),
            "params stay for templating"
        );
        assert!(main_query.contains("{{minimum}}"));
        // defaults landed in context; node-config override present
        assert_eq!(wf.context.get("minimum"), Some(&json!(100)));
        assert_eq!(wf.context.get("dimension"), Some(&json!("region")));

        // guard: main -> guard edge, query raises via error()
        let guard_query = wf
            .graph
            .node_indices()
            .filter_map(|i| wf.graph.node_weight(i))
            .find(|n| n.config.to_string().contains("error("))
            .map(|n| n.config["query"].as_str().expect("query").to_string())
            .expect("guard node");
        assert!(guard_query.contains("revenue_is_positive"));
        assert!(guard_query.contains("\"input_0\""));
        // main -> guard edge exists
        let has_guard_edge = wf.graph.edge_indices().any(|e| {
            let (a, b) = wf.graph.edge_endpoints(e).expect("endpoints");
            let ta = wf.graph.node_weight(a).expect("n").type_id.clone();
            let tb = wf.graph.node_weight(b).expect("n").type_id.clone();
            ta == "core.sql.duckdb" && tb == "core.sql.duckdb"
        });
        assert!(has_guard_edge);
    }

    #[test]
    fn expand_is_deterministic_across_runs() {
        let (dir, _) = template_dir();
        let ids = |cfg: JsonValue| {
            let mut wf = workflow_with_template(cfg);
            expand_templates(&mut wf, Some(dir.path())).expect("expand");
            let mut v: Vec<String> = wf
                .graph
                .node_indices()
                .map(|i| wf.graph.node_weight(i).expect("n").id.to_string())
                .collect();
            v.sort();
            v
        };
        let a = ids(json!({"template": "revenue.sql", "params": {"dimension": "region"}}));
        let b = ids(json!({"template": "revenue.sql", "params": {"dimension": "region"}}));
        assert_eq!(a, b, "uuid5 ids must be stable");
    }

    #[test]
    fn expand_fails_on_missing_file_and_missing_param() {
        let (dir, _) = template_dir();
        let mut wf = workflow_with_template(json!({"template": "nope.sql"}));
        let err = expand_templates(&mut wf, Some(dir.path())).expect_err("missing file");
        assert!(err.to_string().contains("cannot read"), "got: {err}");

        // dimension has no default and none provided -> explicit error
        let mut wf = workflow_with_template(json!({"template": "revenue.sql"}));
        let err = expand_templates(&mut wf, Some(dir.path())).expect_err("missing param");
        assert!(err.to_string().contains("'dimension'"), "got: {err}");
    }

    #[test]
    fn expand_second_pass_is_noop() {
        let (dir, _) = template_dir();
        let mut wf = workflow_with_template(json!({
            "template": "revenue.sql",
            "params": { "dimension": "region" }
        }));
        expand_templates(&mut wf, Some(dir.path())).expect("first");
        let before = wf.graph.node_count();
        expand_templates(&mut wf, Some(dir.path())).expect("second");
        assert_eq!(wf.graph.node_count(), before);
    }
}
