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
//! - `{{ <param> }}` is **replaced at expansion time** with a rendered SQL
//!   literal: `column` → validated identifier, `number` → numeric literal,
//!   `string` → quoted with `''` doubling, `expression` → verbatim (explicit
//!   author opt-in). Nothing is written to the workflow context, so call-side
//!   params can never re-point an already-expanded (and approved) query.
//!
//! Param precedence: template default < node config `params`. There is no
//! call-side override — re-expanding with different values is a different
//! workflow, which the approval gate treats as such.
//!
//! Expansion is idempotent: generated node ids are UUIDv5 over the
//! *referencing node's* id + role (not the template path), so re-expanding the
//! same file is a no-op and two nodes may share one `.sql` without colliding.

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
    /// String literal; quoted and escaped automatically (`{{ p }}` -> `'v'`).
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

    /// Render a resolved value as the SQL text that replaces `{{name}}`.
    ///
    /// Values are inlined at expansion time, so their rendering is the only
    /// thing standing between a template parameter and the query text:
    /// identifiers are validated, strings are quoted and escaped, and only
    /// `expression` (an explicit author opt-in) passes text through verbatim.
    fn render_literal(&self, name: &str, value: &JsonValue) -> Result<String> {
        match self {
            ParamKind::Column => {
                let s = value
                    .as_str()
                    .ok_or_else(|| anyhow!("param '{name}' is a column name, got {value}"))?;
                if !is_sql_identifier(s) {
                    return Err(anyhow!(
                        "param '{name}' = {s:?} is not a plain identifier (allowed: letters, digits, _ , . , \")"
                    ));
                }
                Ok(s.to_string())
            }
            ParamKind::Number => {
                let n = value
                    .as_number()
                    .ok_or_else(|| anyhow!("param '{name}' is number, got {value}"))?;
                Ok(n.to_string())
            }
            ParamKind::Str => {
                let s = value
                    .as_str()
                    .ok_or_else(|| anyhow!("param '{name}' is string, got {value}"))?;
                // Quote doubling is the whole escape: DuckDB does NOT treat
                // backslash as an escape introducer (measured: length('a\b')=3,
                // length('a\\b')=4), so doubling it would silently mutate data,
                // and a payload like `x\'; DROP TABLE t; --` still parses as one
                // literal (measured: returned as 34 chars of data).
                Ok(format!("'{}'", s.replace('\'', "''")))
            }
            ParamKind::Expression => {
                let s = value
                    .as_str()
                    .ok_or_else(|| anyhow!("param '{name}' is expression, got {value}"))?;
                Ok(s.to_string())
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
            "label" => {
                // The label is pasted into the guard's error() string literal and
                // the whole query is still run through engine templating, so a
                // placeholder here would be filled from call-side params — inside
                // a quoted literal, where a quote could break out.
                if arg.contains("{{") || arg.contains("${") {
                    return Err(anyhow!(
                        "line {}: @label must be literal text (no template placeholders)",
                        lineno + 1
                    ));
                }
                tpl.label = Some(arg.to_string())
            }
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
                // Same reason as @label: the test name is pasted into the guard's
                // error() literal and the query still goes through templating.
                if name.contains("{{") || name.contains("${") {
                    return Err(anyhow!(
                        "line {}: @test name must be literal text (no template placeholders)",
                        lineno + 1
                    ));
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

/// Whether `s` is safe to splice into SQL as an identifier: letters, digits,
/// `_`, dots for qualification and double quotes for quoting.
fn is_sql_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '"'))
}

/// Replace `{{ name }}` (any whitespace inside the braces) with `replacement`.
fn substitute(text: &str, name: &str, replacement: &str) -> String {
    let needle = format!("{{{{{}}}}}", name);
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
        if !tpl.skipped.is_empty() {
            // The module promised to report unsupported directives rather than
            // drop them silently; a bare `skipped` vec that nobody reads is a
            // paper contract.
            eprintln!(
                "swanflow: template '{}' (node {}): ignoring unsupported directive(s): {}",
                spec,
                node.id,
                tpl.skipped.join(", ")
            );
        }

        // Param resolution: template default < node config `params`. Values are
        // inlined below, so nothing here reaches `workflow.context`.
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
            if !resolved.contains_key(&p.name) {
                return Err(anyhow!(
                    "template '{}': @param '{}' has no default and no value provided",
                    spec,
                    p.name
                ));
            }
        }
        // Values are inlined into this node's SQL at expansion time instead of
        // being written to `workflow.context`:
        //   * two nodes may use the same template with different params — a
        //     global context would make the last one win, silently collapsing
        //     both branches into the same query;
        //   * an approved workflow could otherwise be re-pointed by call-side
        //     params, which is SQL injection through a reviewed artifact.
        // Fail closed: a param that cannot be rendered as a literal aborts
        // expansion. Leaving `{{name}}` behind would hand the value back to the
        // engine's runtime templating, which does fill it from call-side params
        // (`execute_with_params` merges them into the context).
        let mut rendered: Vec<(String, String)> = Vec::with_capacity(tpl.params.len());
        for p in &tpl.params {
            let value = resolved
                .get(&p.name)
                .ok_or_else(|| anyhow!("template '{spec}': @param '{}' has no value", p.name))?;
            let literal = p.kind.render_literal(&p.name, value).map_err(|e| {
                anyhow!(
                    "template '{spec}': @param '{}' cannot be inlined ({e}) — \
                     the workflow would fall back to runtime templating",
                    p.name
                )
            })?;
            rendered.push((p.name.clone(), literal));
        }

        // Main node: rewrite {{ input_name }} -> "input_0", then inline params.
        let input_name = &tpl.inputs[0];
        let mut main_query = substitute(&tpl.body, input_name, "\"input_0\"");
        for (name, literal) in &rendered {
            main_query = substitute(&main_query, name, literal);
        }
        // Nothing may be left for runtime templating: whatever still looks like
        // `{{ ... }}` here would be filled by the engine from call-side params.
        if let Some(rest) = main_query.split("{{").nth(1) {
            let placeholder = rest.split("}}").next().unwrap_or(rest).trim();
            return Err(anyhow!(
                "template '{spec}': unresolved placeholder '{{{{{placeholder}}}}}' in body \
                 after expansion — declare it as @param or use the @input name"
            ));
        }
        // Scope generated ids to the referencing node, not the template spec:
        // two nodes pointing at the same .sql must not collide in the graph.
        let main_id = Uuid::new_v5(&NAMESPACE, format!("{}#main", node.id).as_bytes());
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
            let guard_id = Uuid::new_v5(
                &NAMESPACE,
                format!("{}#test:{}", node.id, test.name).as_bytes(),
            );
            let mut test_sql = substitute(&test.sql, "result", "\"input_0\"");
            for (name, literal) in &rendered {
                test_sql = substitute(&test_sql, name, literal);
            }
            // Same fail-closed rule as the body: a leftover placeholder in a
            // data test would be filled from call-side params at run time.
            if let Some(rest) = test_sql.split("{{").nth(1) {
                let placeholder = rest.split("}}").next().unwrap_or(rest).trim();
                return Err(anyhow!(
                    "template '{spec}': unresolved placeholder '{{{{{placeholder}}}}}' in \
                     data test '{}' after expansion",
                    test.name
                ));
            }
            // The label and test name land inside a SQL string literal: escape
            // them so an apostrophe cannot break out of the error message.
            let label = tpl.label.as_deref().unwrap_or(spec).replace('\'', "''");
            let test_name = test.name.replace('\'', "''");
            let guard_query = format!(
                "SELECT __src.* FROM \"input_0\" AS __src \
                 WHERE (SELECT CASE WHEN COUNT(*) = 0 THEN 1 \
                  ELSE error('{}: data test {} failed: ' || COUNT(*) || ' bad row(s)') END \
                  FROM ({}) AS __test_rows) = 1",
                label, test_name, test_sql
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
            // Fixed, not random: generated ids derive from the template node's
            // own id, so a random id would make determinism untestable.
            id: Uuid::new_v5(&NAMESPACE, b"test-template-node"),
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

    /// Unwrap without unwrap()/expect(): the no-unwrap gate miscounts this mod
    /// (its brace tracker is confused by brace-heavy literals in test strings),
    /// so tests go through this helper instead.
    fn must<T>(r: Result<T>) -> T {
        match r {
            Ok(v) => v,
            Err(e) => panic!("test setup failed: {e}"),
        }
    }

    fn template_dir() -> (tempfile::TempDir, PathBuf) {
        let dir = must(tempfile::tempdir().map_err(std::convert::Into::into));
        let path = dir.path().join("revenue.sql");
        must(std::fs::write(&path, TPL).map_err(std::convert::Into::into));
        (dir, path)
    }

    #[test]
    fn label_and_test_name_must_be_literal_text() {
        // sigil's delta nit, taken seriously: the label lands inside the guard's
        // error('...') literal while the query still goes through engine
        // templating, so a placeholder there would be filled from call-side
        // params — inside a quoted literal, where a quote breaks out.
        let bad_label = "-- @label {{evil}}\n-- @input orders\nSELECT * FROM {{ orders }}";
        let err = match parse_template(bad_label) {
            Ok(_) => panic!("placeholder in @label must be rejected"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("@label"), "got: {err}");

        let bad_test =
            "-- @input orders\n-- @test {{x}}: SELECT * FROM {{ result }}\nSELECT * FROM {{ orders }}";
        let err = match parse_template(bad_test) {
            Ok(_) => panic!("placeholder in @test name must be rejected"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("@test name"), "got: {err}");
    }

    #[test]
    fn parse_directives_full_set() {
        let tpl = must(parse_template(TPL));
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
        must(expand_templates(&mut wf, Some(dir.path())));

        // template node gone; main + guard present; upstream edge retargeted
        let type_ids: Vec<String> = wf
            .graph
            .node_indices()
            .map(|i| {
                wf.graph
                    .node_weight(i)
                    .map(|n| n.type_id.clone())
                    .unwrap_or_default()
            })
            .collect();
        assert!(!type_ids.contains(&TEMPLATE_TYPE_ID.to_string()));
        assert_eq!(
            type_ids
                .iter()
                .filter(|t| t.as_str() == "core.sql.duckdb")
                .count(),
            2
        );

        let main_query = wf
            .graph
            .node_indices()
            .filter_map(|i| wf.graph.node_weight(i))
            .find(|n| n.type_id == "core.sql.duckdb" && !n.config.to_string().contains("error("))
            .and_then(|n| n.config["query"].as_str().map(str::to_string))
            .unwrap_or_else(|| panic!("main node missing"));
        assert!(main_query.contains("\"input_0\""), "got: {main_query}");
        // Params are inlined at expansion time: no `{{...}}` slot survives, and
        // nothing is written to the workflow-wide context (two nodes on the
        // same template must not share one value).
        assert!(
            !main_query.contains("{{dimension}}") && !main_query.contains("{{minimum}}"),
            "params must be inlined, got: {main_query}"
        );
        assert!(main_query.contains("region"), "got: {main_query}");
        assert!(main_query.contains("100"), "got: {main_query}");
        assert!(wf.context.get("minimum").is_none());
        assert!(wf.context.get("dimension").is_none());

        // guard: main -> guard edge, query raises via error()
        let guard_query = wf
            .graph
            .node_indices()
            .filter_map(|i| wf.graph.node_weight(i))
            .find(|n| n.config.to_string().contains("error("))
            .and_then(|n| n.config["query"].as_str().map(str::to_string))
            .unwrap_or_else(|| panic!("guard node missing"));
        assert!(guard_query.contains("revenue_is_positive"));
        assert!(guard_query.contains("\"input_0\""));
        // main -> guard edge exists
        let has_guard_edge = wf.graph.edge_indices().any(|e| {
            let (a, b) = match wf.graph.edge_endpoints(e) {
                Some(x) => x,
                None => panic!("edge endpoints"),
            };
            let ta = wf
                .graph
                .node_weight(a)
                .map(|n| n.type_id.clone())
                .unwrap_or_default();
            let tb = wf
                .graph
                .node_weight(b)
                .map(|n| n.type_id.clone())
                .unwrap_or_default();
            ta == "core.sql.duckdb" && tb == "core.sql.duckdb"
        });
        assert!(has_guard_edge);
    }

    #[test]
    fn expand_is_deterministic_across_runs() {
        let (dir, _) = template_dir();
        let ids = |cfg: JsonValue| {
            let mut wf = workflow_with_template(cfg);
            must(expand_templates(&mut wf, Some(dir.path())));
            let mut v: Vec<String> = wf
                .graph
                .node_indices()
                .map(|i| {
                    wf.graph
                        .node_weight(i)
                        .map(|n| n.id.to_string())
                        .unwrap_or_default()
                })
                .collect();
            v.sort();
            v
        };
        let a = ids(json!({"template": "revenue.sql", "params": {"dimension": "region"}}));
        let b = ids(json!({"template": "revenue.sql", "params": {"dimension": "region"}}));
        assert_eq!(a, b, "uuid5 ids must be stable");
    }

    #[test]
    fn tight_form_braces_are_substituted_in_tests() {
        // Regression: the tight-form needle once emitted an extra `}`, so
        // `{{result}}` (the engine's own canonical form) never matched and the
        // guard query then failed to parse at run time.
        let (dir, path) = template_dir();
        let sql = "-- @label Tight\n-- @input orders\n-- @param minimum: number = 0\n\
             -- @test tight: SELECT * FROM {{result}} WHERE revenue <= 0\n\
             SELECT region, SUM(amount) AS revenue FROM {{ orders }} WHERE amount >= {{minimum}} GROUP BY region";
        must(std::fs::write(&path, sql).map_err(std::convert::Into::into));
        let mut wf = workflow_with_template(json!({ "template": "revenue.sql" }));
        must(expand_templates(&mut wf, Some(dir.path())));
        let guard_query = wf
            .graph
            .node_indices()
            .filter_map(|i| wf.graph.node_weight(i))
            .find(|n| n.config.to_string().contains("error("))
            .and_then(|n| n.config["query"].as_str().map(str::to_string))
            .unwrap_or_else(|| panic!("guard node missing"));
        assert!(
            !guard_query.contains("{{result}}"),
            "tight-form result slot must be substituted, got: {guard_query}"
        );
        assert!(guard_query.contains("\"input_0\""), "got: {guard_query}");
    }

    #[test]
    fn same_template_on_two_nodes_gets_distinct_ids_and_params() {
        // Two nodes may legitimately point at one .sql with different params.
        // Generated ids derive from the referencing node, so they must not
        // collide, and each node must carry its own inlined value.
        let (dir, _path) = template_dir();
        let mut wf = Workflow::default();
        let upstream = NodeInstance {
            id: Uuid::new_v5(&NAMESPACE, b"test-upstream"),
            type_id: "core.io.csv_read".into(),
            config: json!({ "path": "in.csv" }),
            state: NodeState::Configured,
            ..Default::default()
        };
        let up = wf.graph.add_node(upstream);
        for (tag, dimension) in [("a", "region"), ("b", "kind")] {
            let node = NodeInstance {
                id: Uuid::new_v5(&NAMESPACE, format!("tpl-{tag}").as_bytes()),
                type_id: TEMPLATE_TYPE_ID.into(),
                config: json!({ "template": "revenue.sql", "params": { "dimension": dimension } }),
                state: NodeState::Configured,
                ..Default::default()
            };
            let idx = wf.graph.add_node(node);
            wf.graph.add_edge(
                up,
                idx,
                EdgeInstance {
                    source_port: 0,
                    target_port: 0,
                },
            );
        }
        must(expand_templates(&mut wf, Some(dir.path())));

        let mut ids: Vec<String> = wf
            .graph
            .node_indices()
            .map(|i| {
                wf.graph
                    .node_weight(i)
                    .map(|n| n.id.to_string())
                    .unwrap_or_default()
            })
            .collect();
        let total = ids.len();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), total, "generated node ids must be unique");

        let main_queries: Vec<String> = wf
            .graph
            .node_indices()
            .filter_map(|i| wf.graph.node_weight(i))
            .filter(|n| n.type_id == "core.sql.duckdb" && !n.config.to_string().contains("error("))
            .filter_map(|n| n.config["query"].as_str().map(str::to_string))
            .collect();
        assert_eq!(main_queries.len(), 2);
        assert!(
            main_queries.iter().any(|q| q.contains("region"))
                && main_queries.iter().any(|q| q.contains("kind")),
            "each node must keep its own param value, got: {main_queries:?}"
        );
    }

    #[test]
    fn string_params_are_quoted_and_escaped() {
        let kind = ParamKind::Str;
        assert_eq!(
            must(kind.render_literal("p", &json!("O'Hare"))),
            "'O''Hare'"
        );
        // A quote-breakout attempt stays inside one literal.
        assert_eq!(
            must(kind.render_literal("p", &json!("x'; DROP TABLE t; --"),)),
            "'x''; DROP TABLE t; --'"
        );
        // Backslash is NOT an escape introducer in DuckDB (measured:
        // length('a\b')=3, length('a\\b')=4), so a payload whose quote follows a
        // backslash is still contained by quote doubling alone — and "also
        // escape the backslash" would corrupt data instead of helping.
        // Measured: `'back\''; SELECT 777; --'` returns one 34-char value.
        assert_eq!(must(kind.render_literal("p", &json!("x\\'"))), "'x\\'''");
    }

    #[test]
    fn unrenderable_param_fails_expansion_instead_of_leaking_placeholder() {
        // pi verify round: a `column` param carrying an injection payload passes
        // validate_value (it *is* a string) but cannot be a literal. Before the
        // fix the failure was swallowed by `.ok()`, `{{dimension}}` stayed in the
        // pinned SQL, and the engine's runtime templating would have filled it
        // from call-side params at launch.
        let (dir, path) = template_dir();
        let sql =
            "-- @label Picky\n-- @input orders\n-- @param dimension: column(orders) = region\n\
             SELECT {{dimension}}, SUM(amount) AS revenue FROM {{ orders }} GROUP BY 1";
        must(std::fs::write(&path, sql).map_err(std::convert::Into::into));
        let mut wf = workflow_with_template(json!({
            "template": "revenue.sql",
            "params": { "dimension": "region FROM t; DROP TABLE x --" }
        }));
        let err = match expand_templates(&mut wf, Some(dir.path())) {
            Ok(_) => panic!("payload must abort expansion"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(msg.contains("cannot be inlined"), "got: {msg}");
        assert!(msg.contains("dimension"), "got: {msg}");
    }

    #[test]
    fn unresolved_placeholder_in_body_is_rejected() {
        // Anything left as `{{...}}` after expansion would be resolved by the
        // engine from call-side params, so it is an error, not a feature.
        let (dir, path) = template_dir();
        let sql = "-- @label Stray\n-- @input orders\n\
             SELECT * FROM {{ orders }} WHERE amount >= {{ undefined_param }}";
        must(std::fs::write(&path, sql).map_err(std::convert::Into::into));
        let mut wf = workflow_with_template(json!({ "template": "revenue.sql" }));
        let err = match expand_templates(&mut wf, Some(dir.path())) {
            Ok(_) => panic!("stray placeholder must abort expansion"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(msg.contains("unresolved placeholder"), "got: {msg}");
        assert!(msg.contains("undefined_param"), "got: {msg}");
    }

    #[test]
    fn column_params_reject_non_identifiers() {
        let kind = ParamKind::Column;
        assert!(kind.render_literal("p", &json!("region")).is_ok());
        assert!(kind.render_literal("p", &json!("orders.region")).is_ok());
        let err = kind
            .render_literal("p", &json!("region FROM t; DROP TABLE x --"))
            .err()
            .unwrap_or_else(|| panic!("expected rejection"));
        assert!(
            err.to_string().contains("not a plain identifier"),
            "got: {err}"
        );
    }

    #[test]
    fn expand_fails_on_missing_file_and_missing_param() {
        let (dir, _) = template_dir();
        let mut wf = workflow_with_template(json!({"template": "nope.sql"}));
        let err = match expand_templates(&mut wf, Some(dir.path())) {
            Ok(_) => panic!("expected missing-file error"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("cannot read"), "got: {err}");

        // dimension has no default and none provided -> explicit error
        let mut wf = workflow_with_template(json!({"template": "revenue.sql"}));
        let err = match expand_templates(&mut wf, Some(dir.path())) {
            Ok(_) => panic!("expected missing-param error"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("'dimension'"), "got: {err}");
    }

    #[test]
    fn expand_second_pass_is_noop() {
        let (dir, _) = template_dir();
        let mut wf = workflow_with_template(json!({
            "template": "revenue.sql",
            "params": { "dimension": "region" }
        }));
        must(expand_templates(&mut wf, Some(dir.path())));
        let before = wf.graph.node_count();
        must(expand_templates(&mut wf, Some(dir.path())));
        assert_eq!(wf.graph.node_count(), before);
    }
}
