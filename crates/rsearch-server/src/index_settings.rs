//! Index settings (16.4): what `PUT /{index}/_settings` accepts, how a
//! creation body's settings are checked, and how `GET _settings` renders
//! an index's settings — OpenSearch's string values, nested or
//! `flat_settings`, filtered by name.
//!
//! Dynamic settings rSearch accepts: `number_of_replicas` and
//! `auto_expand_replicas` (stored and reported; rSearch has no shard
//! replicas), `refresh_interval` (the index's batch age), every
//! `blocks.*` (enforced), and `retention_hours` (rSearch's retention).
//! Static ones (`number_of_shards`, `mode`, `analysis.*`) are refused
//! the way OpenSearch refuses a non-dynamic update; anything else is
//! refused as unsupported rather than stored and ignored.

use std::collections::BTreeMap;

use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

use rsearch_metastore::StreamRecord;

use crate::search_api::{es_error, es_error_with};

type Reject = Box<Response>;

/// `index.retention_hours`, rSearch's retention window.
pub const RETENTION: &str = "index.retention_hours";
/// `index.refresh_interval`.
pub const REFRESH_INTERVAL: &str = "index.refresh_interval";

fn bad(error_type: &str, reason: &str) -> Reject {
    Box::new(es_error(StatusCode::BAD_REQUEST, error_type, reason))
}

/// Flatten a settings body to `index.`-prefixed keys, keeping explicit
/// nulls (a reset) — scalars become OpenSearch's strings.
fn flatten(v: &Value, prefix: String, out: &mut BTreeMap<String, Option<Value>>) {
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
        leaf => {
            let key = if prefix.starts_with("index.") {
                prefix
            } else {
                format!("index.{prefix}")
            };
            let value = match leaf {
                Value::Null => None,
                Value::String(_) | Value::Array(_) => Some(leaf.clone()),
                Value::Bool(b) => Some(Value::String(b.to_string())),
                other => Some(Value::String(other.to_string())),
            };
            out.insert(key, value);
        }
    }
}

/// Parse a `PUT _settings` body (`{"settings": {...}}`, `{"index": {...}}`
/// or bare keys; nested or dotted) into flat updates, validated as
/// dynamic settings rSearch honors. `closed` picks the error OpenSearch
/// gives a static setting.
pub fn parse_update(body: &Value, indices: &[&StreamRecord]) -> Result<BTreeMap<String, Option<Value>>, Reject> {
    let settings = body.get("settings").unwrap_or(body);
    let mut flat = BTreeMap::new();
    if settings.is_object() {
        flatten(settings, String::new(), &mut flat);
    }
    if flat.is_empty() {
        return Err(bad(
            "action_request_validation_exception",
            "Validation Failed: 1: no settings to update;",
        ));
    }
    let static_keys: Vec<&String> = flat
        .keys()
        .filter(|k| {
            matches!(k.as_str(), "index.number_of_shards" | "index.mode") || k.starts_with("index.analysis.")
        })
        .collect();
    if !static_keys.is_empty() {
        let keys = static_keys.iter().map(|k| k.as_str()).collect::<Vec<_>>().join(", ");
        let open_list = indices
            .iter()
            .filter(|r| !r.closed)
            .map(|r| r.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        if !open_list.is_empty() {
            return Err(bad(
                "illegal_argument_exception",
                &format!("Can't update non dynamic settings [[{keys}]] for open indices [[{open_list}]]"),
            ));
        }
        if let Some(key) = static_keys.iter().find(|k| k.as_str() == "index.number_of_shards") {
            return Err(bad(
                "illegal_argument_exception",
                &format!("final index setting [{key}], not updateable"),
            ));
        }
        return Err(bad(
            "settings_exception",
            &format!("updating [{keys}] is not supported by rSearch; recreate the index instead"),
        ));
    }
    let mut out = BTreeMap::new();
    for (key, value) in flat {
        if !is_dynamic(&key) {
            return Err(bad(
                "settings_exception",
                &format!("setting [{key}] is not supported by rSearch"),
            ));
        }
        let value = match value {
            Some(v) => Some(validate(&key, &v)?),
            None => None,
        };
        out.insert(key, value);
    }
    Ok(out)
}

fn is_dynamic(key: &str) -> bool {
    key == RETENTION
        || (rsearch_metastore::STORED_SETTINGS.contains(&key) && key != "index.number_of_shards")
}

/// Check (and normalize to OpenSearch's string form) one setting value.
pub fn validate(key: &str, value: &Value) -> Result<Value, Reject> {
    let raw = match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let parse_failed = || {
        bad(
            "illegal_argument_exception",
            &format!("Failed to parse value [{raw}] for setting [{key}]"),
        )
    };
    match key {
        "index.number_of_shards" | "index.number_of_replicas" => {
            let n: u32 = raw.parse().map_err(|_| parse_failed())?;
            if key == "index.number_of_shards" && n == 0 {
                return Err(parse_failed());
            }
            Ok(Value::String(n.to_string()))
        }
        "index.auto_expand_replicas" => {
            let ok = raw == "false"
                || raw.split_once('-').is_some_and(|(min, max)| {
                    min.parse::<u32>().is_ok() && (max == "all" || max.parse::<u32>().is_ok())
                });
            if ok {
                Ok(Value::String(raw))
            } else {
                Err(bad(
                    "illegal_argument_exception",
                    &format!("failed to parse [{key}] from value [{raw}] at index -1"),
                ))
            }
        }
        REFRESH_INTERVAL => match parse_time_value(&raw) {
            Some(_) => Ok(Value::String(raw)),
            None => Err(bad("illegal_argument_exception", &format!("failed to parse [{raw}]"))),
        },
        RETENTION => match raw.parse::<i32>() {
            Ok(h) if h >= 0 => Ok(Value::String(h.to_string())),
            _ => Err(parse_failed()),
        },
        k if k.starts_with("index.blocks.") => match raw.as_str() {
            "true" | "false" => Ok(Value::String(raw)),
            _ => Err(bad(
                "illegal_argument_exception",
                &format!("Failed to parse value [{raw}] as only [true] or [false] are allowed."),
            )),
        },
        _ => Ok(value.clone()),
    }
}

/// Check the stored settings of a creation body (templates composed in):
/// a value rSearch would report back must parse.
pub fn validate_create(settings: &BTreeMap<String, Value>) -> Result<(), Reject> {
    for (key, value) in settings {
        validate(key, value)?;
    }
    Ok(())
}

pub use rsearch_common::time_value::parse_time_value;

/// Every setting `GET _settings` reports for `stream`, flat.
pub fn flat_settings(stream: &StreamRecord) -> BTreeMap<String, Value> {
    let mut flat: BTreeMap<String, Value> = BTreeMap::new();
    let s = |v: &str| Value::String(v.to_string());
    flat.insert("index.number_of_shards".into(), s("1"));
    flat.insert("index.number_of_replicas".into(), s("0"));
    flat.insert("index.provided_name".into(), s(&stream.name));
    flat.insert("index.creation_date".into(), s(&stream.created_ms.to_string()));
    flat.insert("index.mode".into(), s(&stream.mode));
    if let Some(hours) = stream.retention_hours {
        flat.insert(RETENTION.into(), s(&hours.to_string()));
    }
    if stream.closed {
        flat.insert("index.verified_before_close".into(), s("true"));
    }
    for (k, v) in &stream.settings {
        flat.insert(k.clone(), v.clone());
    }
    if let Ok(mapping) = rsearch_index::IndexMapping::from_json(&stream.mapping)
        && let Some(analysis) = mapping.analysis_json()
    {
        let mut nested = BTreeMap::new();
        flatten(&json!({"index": {"analysis": analysis}}), String::new(), &mut nested);
        flat.extend(nested.into_iter().filter_map(|(k, v)| v.map(|v| (k, v))));
    }
    flat
}

/// Defaults reported under `include_defaults` for settings not set.
fn default_settings(stream: &StreamRecord, refresh_secs: (u64, u64)) -> BTreeMap<String, Value> {
    let secs = if stream.is_document_mode() {
        refresh_secs.1
    } else {
        refresh_secs.0
    };
    let mut d = BTreeMap::new();
    d.insert(REFRESH_INTERVAL.to_string(), Value::String(format!("{secs}s")));
    d.insert("index.max_result_window".to_string(), Value::String("10000".into()));
    d.insert("index.auto_expand_replicas".to_string(), Value::String("false".into()));
    for block in crate::index_state::Block::ALL {
        d.insert(format!("index.blocks.{}", block.name()), Value::String("false".into()));
    }
    d
}

/// Options of `GET _settings`.
#[derive(Default)]
pub struct RenderOptions<'a> {
    pub flat: bool,
    pub include_defaults: bool,
    /// The `{name}` path filter: comma-separated keys or globs.
    pub names: Option<&'a str>,
    pub refresh_secs: (u64, u64),
}

/// One index's `GET _settings` entry, or None when a name filter leaves
/// nothing (OpenSearch omits such an index).
pub fn render(stream: &StreamRecord, opts: &RenderOptions) -> Option<Value> {
    let keep = |key: &str| match opts.names {
        None => true,
        Some(names) => names
            .split(',')
            .map(str::trim)
            .any(|p| rsearch_metastore::glob_matches(p, key)),
    };
    let set: BTreeMap<String, Value> = flat_settings(stream).into_iter().filter(|(k, _)| keep(k)).collect();
    let defaults: BTreeMap<String, Value> = if opts.include_defaults {
        default_settings(stream, opts.refresh_secs)
            .into_iter()
            .filter(|(k, _)| !set.contains_key(k) && !stream.settings.contains_key(k) && keep(k))
            .collect()
    } else {
        BTreeMap::new()
    };
    if set.is_empty() && defaults.is_empty() {
        return None;
    }
    let shape = |m: BTreeMap<String, Value>| {
        if opts.flat {
            Value::Object(m.into_iter().collect())
        } else {
            rsearch_metastore::nest_settings(m)
        }
    };
    let mut out = json!({"settings": shape(set)});
    if opts.include_defaults {
        out["defaults"] = shape(defaults);
    }
    Some(out)
}

/// The 400 OpenSearch gives `/_close` or `/_open` without an index.
pub fn index_missing() -> Response {
    es_error_with(
        StatusCode::BAD_REQUEST,
        "action_request_validation_exception",
        "Validation Failed: 1: index is missing;",
        json!({}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(closed: bool) -> StreamRecord {
        StreamRecord {
            id: 1,
            name: "movies".into(),
            mapping: json!({}),
            retention_hours: None,
            mode: "log".into(),
            settings: BTreeMap::new(),
            closed,
            created_ms: 7,
        }
    }

    fn status(r: &Response) -> (u16, String) {
        (r.status().as_u16(), format!("{:?}", r.status()))
    }

    #[test]
    fn update_bodies_flatten_and_validate() {
        let open = record(false);
        let set = parse_update(
            &json!({"settings": {"index.blocks.write": true, "index": {"number_of_replicas": 4}}}),
            &[&open],
        )
        .unwrap();
        assert_eq!(set["index.blocks.write"], Some(json!("true")));
        assert_eq!(set["index.number_of_replicas"], Some(json!("4")));
        let reset = parse_update(&json!({"refresh_interval": null}), &[&open]).unwrap();
        assert_eq!(reset[REFRESH_INTERVAL], None);
        assert_eq!(status(&parse_update(&json!({}), &[&open]).unwrap_err()).0, 400);
        assert_eq!(status(&parse_update(&json!({"index.number_of_shards": 2}), &[&open]).unwrap_err()).0, 400);
        assert_eq!(status(&parse_update(&json!({"index.codec": "x"}), &[&open]).unwrap_err()).0, 400);
        assert_eq!(status(&parse_update(&json!({"index.blocks.write": "maybe"}), &[&open]).unwrap_err()).0, 400);
        assert_eq!(status(&parse_update(&json!({"refresh_interval": "bogus"}), &[&open]).unwrap_err()).0, 400);
    }

    #[test]
    fn render_filters_and_flattens() {
        let mut r = record(true);
        r.settings.insert("index.blocks.write".into(), json!("true"));
        let opts = RenderOptions {
            names: Some("index.blocks*"),
            ..Default::default()
        };
        assert_eq!(render(&r, &opts).unwrap(), json!({"settings": {"index": {"blocks": {"write": "true"}}}}));
        let opts = RenderOptions {
            flat: true,
            names: Some("index.number_of_replicas,index.verified_before_close"),
            ..Default::default()
        };
        assert_eq!(
            render(&r, &opts).unwrap(),
            json!({"settings": {"index.number_of_replicas": "0", "index.verified_before_close": "true"}})
        );
        let opts = RenderOptions {
            names: Some("index.nothing"),
            ..Default::default()
        };
        assert!(render(&r, &opts).is_none());
    }
}
