//! Index templates (OpenSearch composable `_index_template`, reusable
//! `_component_template`, and legacy `_template`): the stored forms and
//! the pure composition rules that decide what a new index starts with.
//! Used by the state machine (auto-created indices) and by the server
//! (`PUT /{index}`, `_simulate`), so both apply identical rules.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::types::{AliasProps, glob_matches};

/// The `template` block of a template: what a matching index gets.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TemplateBody {
    /// Settings in OpenSearch's normalized form: nested under `index`,
    /// scalar values as strings (see [`normalize_settings`]).
    pub settings: Option<Value>,
    /// Mappings as the client sent them (what GET returns).
    pub mappings: Option<Value>,
    /// The same mappings in rSearch's canonical stored form (validated,
    /// normalizers resolved): what an index created from it is given.
    pub canonical_mappings: Option<Value>,
    /// Aliases a matching index is added to.
    pub aliases: Option<BTreeMap<String, AliasProps>>,
}

/// A composable index template (`_index_template`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct IndexTemplate {
    /// Index name globs the template applies to.
    pub index_patterns: Vec<String>,
    /// Its own settings/mappings/aliases (applied after the components).
    pub template: Option<TemplateBody>,
    /// Component templates merged in order, before `template`.
    pub composed_of: Vec<String>,
    /// Highest priority wins when several match; absent = 0.
    pub priority: Option<i64>,
    /// User version number.
    pub version: Option<i64>,
    /// User metadata (`_meta`).
    pub meta: Option<Value>,
    /// `data_stream` marker, stored and reported.
    pub data_stream: Option<Value>,
}

/// A component template (`_component_template`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ComponentTemplate {
    /// The reusable block.
    pub template: TemplateBody,
    /// User version number.
    pub version: Option<i64>,
    /// User metadata (`_meta`).
    pub meta: Option<Value>,
}

/// A legacy template (`_template`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LegacyTemplate {
    /// Index name globs the template applies to.
    pub index_patterns: Vec<String>,
    /// Matching legacy templates merge in ascending order; higher wins.
    pub order: i64,
    /// User version number.
    pub version: Option<i64>,
    /// Settings/mappings/aliases.
    pub body: TemplateBody,
}

/// Every template, by kind and name.
#[derive(Debug, Clone, Default)]
pub struct TemplateSet {
    /// Composable templates.
    pub index: BTreeMap<String, IndexTemplate>,
    /// Component templates.
    pub component: BTreeMap<String, ComponentTemplate>,
    /// Legacy templates.
    pub legacy: BTreeMap<String, LegacyTemplate>,
}

/// What a new index starts with.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Composed {
    /// Normalized nested settings (`{}` when none).
    pub settings: Value,
    /// Display mappings, when any template carried mappings.
    pub mappings: Option<Value>,
    /// Canonical mappings to store on the index.
    pub canonical_mappings: Option<Value>,
    /// Aliases to add.
    pub aliases: BTreeMap<String, AliasProps>,
}

impl Composed {
    fn new() -> Self {
        Self {
            settings: Value::Object(Map::new()),
            ..Default::default()
        }
    }

    /// Lay `body` over what has been composed so far.
    pub fn apply(&mut self, body: &TemplateBody) {
        if let Some(settings) = &body.settings {
            self.settings = merge_settings(&self.settings, settings);
        }
        if let Some(m) = &body.mappings {
            self.mappings = Some(match &self.mappings {
                Some(base) => merge_mappings(base, m),
                None => m.clone(),
            });
        }
        if let Some(m) = &body.canonical_mappings {
            self.canonical_mappings = Some(match &self.canonical_mappings {
                Some(base) => merge_mappings(base, m),
                None => m.clone(),
            });
        }
        if let Some(aliases) = &body.aliases {
            for (name, props) in aliases {
                self.aliases.insert(name.clone(), props.clone());
            }
        }
    }

    /// `settings.index.mode`, rSearch's index mode setting.
    pub fn mode(&self) -> Option<&str> {
        self.settings.pointer("/index/mode").and_then(Value::as_str)
    }
}

impl TemplateSet {
    /// The composable template that applies to `index`: the matching one
    /// with the highest priority (ties cannot be stored for overlapping
    /// patterns; by name otherwise).
    pub fn matching_index_template(&self, index: &str) -> Option<(&str, &IndexTemplate)> {
        self.index
            .iter()
            .filter(|(_, t)| t.index_patterns.iter().any(|p| glob_matches(p, index)))
            .max_by(|a, b| {
                a.1.priority
                    .unwrap_or(0)
                    .cmp(&b.1.priority.unwrap_or(0))
                    .then_with(|| b.0.cmp(a.0))
            })
            .map(|(n, t)| (n.as_str(), t))
    }

    /// Compose one composable template: its components in order, then its
    /// own block. A missing component contributes nothing.
    pub fn compose_index_template(&self, template: &IndexTemplate) -> Composed {
        let mut out = Composed::new();
        for name in &template.composed_of {
            if let Some(c) = self.component.get(name) {
                out.apply(&c.template);
            }
        }
        if let Some(body) = &template.template {
            out.apply(body);
        }
        out
    }

    /// What a new index called `index` starts with: the best composable
    /// template if one matches, else every matching legacy template in
    /// ascending `order`. None when nothing matches.
    pub fn compose_for(&self, index: &str) -> Option<Composed> {
        if let Some((_, t)) = self.matching_index_template(index) {
            return Some(self.compose_index_template(t));
        }
        let mut legacy: Vec<(&String, &LegacyTemplate)> = self
            .legacy
            .iter()
            .filter(|(_, t)| t.index_patterns.iter().any(|p| glob_matches(p, index)))
            .collect();
        if legacy.is_empty() {
            return None;
        }
        legacy.sort_by(|a, b| a.1.order.cmp(&b.1.order).then_with(|| a.0.cmp(b.0)));
        let mut out = Composed::new();
        for (_, t) in legacy {
            out.apply(&t.body);
        }
        Some(out)
    }

    /// Composable templates (other than `except`) whose patterns could
    /// match a name one of `patterns` matches, with the same priority:
    /// OpenSearch refuses to store such a pair.
    pub fn same_priority_overlaps(
        &self,
        except: &str,
        patterns: &[String],
        priority: i64,
    ) -> Vec<(&str, &IndexTemplate)> {
        self.index
            .iter()
            .filter(|(n, t)| {
                n.as_str() != except
                    && t.priority.unwrap_or(0) == priority
                    && patterns_overlap(patterns, &t.index_patterns)
            })
            .map(|(n, t)| (n.as_str(), t))
            .collect()
    }
}

/// Whether any pattern of `a` and any of `b` can match a common name.
pub fn patterns_overlap(a: &[String], b: &[String]) -> bool {
    a.iter().any(|x| b.iter().any(|y| globs_intersect(x, y)))
}

/// Whether two `*` globs match at least one common string.
pub fn globs_intersect(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    // reach[i][j]: the prefixes a[..i] and b[..j] can match a common string.
    let mut reach = vec![vec![false; b.len() + 1]; a.len() + 1];
    reach[0][0] = true;
    for i in 0..=a.len() {
        for j in 0..=b.len() {
            if !reach[i][j] {
                continue;
            }
            if i < a.len() && a[i] == b'*' {
                // The star matches nothing more...
                reach[i + 1][j] = true;
                // ...or swallows b's next symbol.
                if j < b.len() {
                    reach[i][j + 1] = true;
                }
            }
            if j < b.len() && b[j] == b'*' {
                reach[i][j + 1] = true;
                if i < a.len() {
                    reach[i + 1][j] = true;
                }
            }
            if i < a.len() && j < b.len() && a[i] == b[j] {
                reach[i + 1][j + 1] = true;
            }
        }
    }
    reach[a.len()][b.len()]
}

/// OpenSearch's settings normalization: nested objects and dotted keys
/// flatten to `index.`-prefixed keys, scalars become strings, and the
/// result nests again (`{"number_of_shards": 2}` →
/// `{"index": {"number_of_shards": "2"}}`). Nulls are dropped.
pub fn normalize_settings(settings: &Value) -> Value {
    let mut flat: BTreeMap<String, Value> = BTreeMap::new();
    flatten(settings, String::new(), &mut flat);
    nest(flat)
}

fn flatten(v: &Value, prefix: String, out: &mut BTreeMap<String, Value>) {
    match v {
        Value::Object(map) => {
            for (k, child) in map {
                let key = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten(child, key, out);
            }
        }
        Value::Null => {}
        other => {
            let key = if prefix.starts_with("index.") || prefix == "index" {
                prefix
            } else {
                format!("index.{prefix}")
            };
            out.insert(key, stringify(other));
        }
    }
}

fn stringify(v: &Value) -> Value {
    match v {
        Value::String(_) => v.clone(),
        Value::Array(items) => Value::Array(items.iter().map(stringify).collect()),
        Value::Number(n) => Value::String(n.to_string()),
        Value::Bool(b) => Value::String(b.to_string()),
        other => Value::String(other.to_string()),
    }
}

fn nest(flat: BTreeMap<String, Value>) -> Value {
    let mut root = Map::new();
    for (key, value) in flat {
        let parts: Vec<&str> = key.split('.').collect();
        let mut node = &mut root;
        for part in &parts[..parts.len() - 1] {
            let entry = node
                .entry(part.to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            if !entry.is_object() {
                // `a: 1` and `a.b: 2` together: the deeper key wins.
                *entry = Value::Object(Map::new());
            }
            node = entry.as_object_mut().expect("object just ensured");
        }
        node.insert(parts[parts.len() - 1].to_string(), value);
    }
    Value::Object(root)
}

/// The flat `index.*` settings an index stores from its (composed)
/// creation settings: the [`STORED_SETTINGS`] (the analysis chain lives
/// in the mapping, `index.mode` and `index.retention_hours` in columns
/// of their own).
pub fn stored_settings(settings: &Value) -> BTreeMap<String, Value> {
    let mut flat: BTreeMap<String, Value> = BTreeMap::new();
    flatten(settings, String::new(), &mut flat);
    flat.retain(|k, _| STORED_SETTINGS.contains(&k.as_str()));
    flat
}

/// The `index.*` settings an index stores and reports as set: the ones
/// rSearch honors (blocks, `refresh_interval`) or that are inherent to
/// its layout (shard and replica counts). Anything else in a creation
/// body is ignored, as it always was.
pub const STORED_SETTINGS: &[&str] = &[
    "index.number_of_shards",
    "index.number_of_replicas",
    "index.auto_expand_replicas",
    "index.refresh_interval",
    "index.blocks.read",
    "index.blocks.write",
    "index.blocks.read_only",
    "index.blocks.read_only_allow_delete",
    "index.blocks.metadata",
];

/// Flatten settings JSON (nested or dotted, with or without the
/// `index.` prefix) to `index.`-prefixed keys with string values.
pub fn flat_settings(settings: &Value) -> BTreeMap<String, Value> {
    let mut flat: BTreeMap<String, Value> = BTreeMap::new();
    flatten(settings, String::new(), &mut flat);
    flat
}

/// Nest flat dotted keys into OpenSearch's nested settings JSON.
pub fn nest_settings(flat: BTreeMap<String, Value>) -> Value {
    nest(flat)
}

/// Lay normalized `overlay` settings over normalized `base` (key-wise).
pub fn merge_settings(base: &Value, overlay: &Value) -> Value {
    let mut flat: BTreeMap<String, Value> = BTreeMap::new();
    flatten(base, String::new(), &mut flat);
    flatten(overlay, String::new(), &mut flat);
    nest(flat)
}

/// Lay `overlay` mappings over `base`, as OpenSearch composes templates:
/// `properties` merge field by field (object fields recursively; a field
/// redefined by the overlay replaces the base definition), the canonical
/// `_normalizers` table merges by name, and any other key is replaced.
pub fn merge_mappings(base: &Value, overlay: &Value) -> Value {
    let (Some(b), Some(o)) = (base.as_object(), overlay.as_object()) else {
        return overlay.clone();
    };
    let mut out = b.clone();
    for (key, value) in o {
        let merged = match (key.as_str(), out.get(key)) {
            ("properties", Some(existing)) => merge_properties(existing, value),
            ("_normalizers", Some(Value::Object(existing))) => {
                let mut m = existing.clone();
                if let Some(add) = value.as_object() {
                    m.extend(add.clone());
                }
                Value::Object(m)
            }
            _ => value.clone(),
        };
        out.insert(key.clone(), merged);
    }
    Value::Object(out)
}

fn merge_properties(base: &Value, overlay: &Value) -> Value {
    let (Some(b), Some(o)) = (base.as_object(), overlay.as_object()) else {
        return overlay.clone();
    };
    let mut out = b.clone();
    for (field, def) in o {
        let is_object = |d: &Value| {
            d.get("properties").is_some()
                && d.get("type").is_none_or(|t| t == "object")
        };
        let merged = match out.get(field) {
            Some(existing) if is_object(existing) && is_object(def) => merge_mappings(existing, def),
            _ => def.clone(),
        };
        out.insert(field.clone(), merged);
    }
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn glob_intersection() {
        assert!(globs_intersect("logs-*", "logs-*"));
        assert!(globs_intersect("logs-*", "*-2020"));
        assert!(globs_intersect("lg-b1x", "lg-*"));
        assert!(globs_intersect("*", "anything"));
        assert!(!globs_intersect("logs-*", "metrics-*"));
        assert!(!globs_intersect("a", "b"));
        assert!(globs_intersect("a*b", "*c*"));
        assert!(!globs_intersect("ab", "a*c"));
    }

    #[test]
    fn settings_normalize_like_opensearch() {
        assert_eq!(
            normalize_settings(&json!({"number_of_shards": 2, "index": {"refresh_interval": "5s"},
                "index.number_of_replicas": 0, "analysis": {"normalizer": {"n": {"filter": ["lowercase"]}}}})),
            json!({"index": {
                "number_of_shards": "2", "refresh_interval": "5s", "number_of_replicas": "0",
                "analysis": {"normalizer": {"n": {"filter": ["lowercase"]}}}
            }})
        );
        assert_eq!(normalize_settings(&json!({})), json!({}));
    }

    #[test]
    fn mappings_merge_field_by_field() {
        let base = json!({"properties": {"a": {"type": "keyword"}, "o": {"properties": {"x": {"type": "long"}}}},
                          "_normalizers": {"n1": {}}});
        let over = json!({"properties": {"a": {"type": "text"}, "b": {"type": "long"},
                          "o": {"properties": {"y": {"type": "long"}}}}, "_normalizers": {"n2": {}}});
        assert_eq!(
            merge_mappings(&base, &over),
            json!({"properties": {"a": {"type": "text"}, "b": {"type": "long"},
                   "o": {"properties": {"x": {"type": "long"}, "y": {"type": "long"}}}},
                   "_normalizers": {"n1": {}, "n2": {}}})
        );
    }

    fn body(mapping: Value) -> TemplateBody {
        TemplateBody {
            mappings: Some(mapping.clone()),
            canonical_mappings: Some(mapping),
            ..Default::default()
        }
    }

    #[test]
    fn composition_order_and_precedence() {
        let mut set = TemplateSet::default();
        set.component.insert(
            "c1".into(),
            ComponentTemplate {
                template: body(json!({"properties": {"a": {"type": "keyword"}}})),
                ..Default::default()
            },
        );
        set.component.insert(
            "c2".into(),
            ComponentTemplate {
                template: body(json!({"properties": {"a": {"type": "text"}, "b": {"type": "long"}}})),
                ..Default::default()
            },
        );
        set.index.insert(
            "hi".into(),
            IndexTemplate {
                index_patterns: vec!["t-*".into()],
                composed_of: vec!["c1".into(), "c2".into()],
                template: Some(body(json!({"properties": {"c": {"type": "date"}}}))),
                priority: Some(10),
                ..Default::default()
            },
        );
        set.index.insert(
            "lo".into(),
            IndexTemplate {
                index_patterns: vec!["t-*".into()],
                priority: Some(1),
                ..Default::default()
            },
        );
        set.legacy.insert(
            "l".into(),
            LegacyTemplate {
                index_patterns: vec!["*".into()],
                body: body(json!({"properties": {"z": {"type": "long"}}})),
                ..Default::default()
            },
        );
        let c = set.compose_for("t-1").unwrap();
        assert_eq!(
            c.mappings.unwrap(),
            json!({"properties": {"a": {"type": "text"}, "b": {"type": "long"}, "c": {"type": "date"}}})
        );
        // No composable match: the legacy templates apply.
        let c = set.compose_for("other").unwrap();
        assert_eq!(c.mappings.unwrap(), json!({"properties": {"z": {"type": "long"}}}));
        set.legacy.clear();
        assert!(set.compose_for("other").is_none());
        assert_eq!(set.same_priority_overlaps("x", &["t-1*".into()], 10).len(), 1);
        assert!(set.same_priority_overlaps("hi", &["t-*".into()], 10).is_empty());
    }
}
