//! Apply handlers for index templates, and index creation with what the
//! templates (or an explicit `PUT /{index}`) give a new index: mode,
//! mapping and aliases, all in one transaction.

use std::collections::BTreeMap;
use std::ops::Bound;

use super::apply::fail;
use super::apply_alias::{all_aliases, k_alias, k_alias_by_index, validate_alias_name};
use super::apply_data::{create_stream_row, live_stream};
use super::command::{ApplyError, Reply};
use super::index::k_str;
use super::keys::KeyReader;
use super::rows::{AliasRow, decode};
use super::tables::{ALIASES, ALIASES_BY_INDEX, COMPONENT_TEMPLATES, INDEX_TEMPLATES, LEGACY_TEMPLATES, STREAMS_BY_NAME};
use super::tables::Table;
use super::txn::{StoreResult, Txn, TxnMut};
use crate::templates::{ComponentTemplate, IndexTemplate, LegacyTemplate, TemplateSet};
use crate::types::{AliasProps, StreamMode, glob_matches};

fn rejected(status: u16, error_type: &str, reason: String) -> ApplyError {
    ApplyError::Rejected {
        status,
        error_type: error_type.to_string(),
        reason,
    }
}

fn load<T: serde::de::DeserializeOwned, X: Txn>(txn: &X, table: Table) -> StoreResult<BTreeMap<String, T>> {
    let mut out = BTreeMap::new();
    txn.scan(table, Bound::Unbounded, Bound::Unbounded, &mut |k, v| {
        out.insert(KeyReader::new(k).str()?, decode(v)?);
        Ok(true)
    })?;
    Ok(out)
}

/// Every stored template.
pub(crate) fn template_set<T: Txn>(txn: &T) -> StoreResult<TemplateSet> {
    Ok(TemplateSet {
        index: load(txn, INDEX_TEMPLATES)?,
        component: load(txn, COMPONENT_TEMPLATES)?,
        legacy: load(txn, LEGACY_TEMPLATES)?,
    })
}

/// Which template table a command addresses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum TemplateKind {
    Index,
    Component,
    Legacy,
}

impl TemplateKind {
    fn table(self) -> Table {
        match self {
            TemplateKind::Index => INDEX_TEMPLATES,
            TemplateKind::Component => COMPONENT_TEMPLATES,
            TemplateKind::Legacy => LEGACY_TEMPLATES,
        }
    }
}

pub(crate) fn put_index_template<T: TxnMut>(
    txn: &T,
    name: &str,
    template: &IndexTemplate,
    create: bool,
) -> StoreResult<Reply> {
    let set = template_set(txn)?;
    if create && set.index.contains_key(name) {
        return fail(rejected(400, "illegal_argument_exception", format!("index template [{name}] already exists")));
    }
    let missing: Vec<&str> = template
        .composed_of
        .iter()
        .filter(|c| !set.component.contains_key(c.as_str()))
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return fail(rejected(
            400,
            "invalid_index_template_exception",
            format!(
                "index_template [{name}] invalid, cause [index template [{name}] specifies component \
                 templates [{}] that do not exist]",
                missing.join(", ")
            ),
        ));
    }
    let priority = template.priority.unwrap_or(0);
    let clashes = set.same_priority_overlaps(name, &template.index_patterns, priority);
    if !clashes.is_empty() {
        let names: Vec<&str> = clashes.iter().map(|(n, _)| *n).collect();
        let detail: Vec<String> = clashes
            .iter()
            .map(|(n, t)| format!("{n} => [{}]", t.index_patterns.join(", ")))
            .collect();
        return fail(rejected(
            400,
            "illegal_argument_exception",
            format!(
                "index template [{name}] has index patterns [{}] matching patterns from existing \
                 templates [{}] with patterns ({}) that have the same priority [{priority}], multiple \
                 index templates may not match during index creation, please use a different priority",
                template.index_patterns.join(", "),
                names.join(","),
                detail.join(",")
            ),
        ));
    }
    txn.put(INDEX_TEMPLATES, &k_str(name), template)?;
    Ok(Reply::Unit)
}

pub(crate) fn put_component_template<T: TxnMut>(
    txn: &T,
    name: &str,
    template: &ComponentTemplate,
    create: bool,
) -> StoreResult<Reply> {
    if create && txn.exists(COMPONENT_TEMPLATES, &k_str(name))? {
        return fail(rejected(
            400,
            "illegal_argument_exception",
            format!("component template [{name}] already exists"),
        ));
    }
    txn.put(COMPONENT_TEMPLATES, &k_str(name), template)?;
    Ok(Reply::Unit)
}

pub(crate) fn put_legacy_template<T: TxnMut>(
    txn: &T,
    name: &str,
    template: &LegacyTemplate,
    create: bool,
) -> StoreResult<Reply> {
    if create && txn.exists(LEGACY_TEMPLATES, &k_str(name))? {
        return fail(rejected(400, "illegal_argument_exception", format!("index_template [{name}] already exists")));
    }
    txn.put(LEGACY_TEMPLATES, &k_str(name), template)?;
    Ok(Reply::Unit)
}

/// Delete the templates of `kind` whose name matches `pattern` (a name or
/// a `*` glob). Nothing matching is OpenSearch's 404; a component still
/// used by an index template is refused.
pub(crate) fn delete_templates<T: TxnMut>(txn: &T, kind: TemplateKind, pattern: &str) -> StoreResult<Reply> {
    let set = template_set(txn)?;
    let all: Vec<&String> = match kind {
        TemplateKind::Index => set.index.keys().collect(),
        TemplateKind::Component => set.component.keys().collect(),
        TemplateKind::Legacy => set.legacy.keys().collect(),
    };
    let names: Vec<String> = all
        .into_iter()
        .filter(|n| glob_matches(pattern, n))
        .cloned()
        .collect();
    if names.is_empty() {
        return fail(rejected(404, "index_template_missing_exception", format!("index_template [{pattern}] missing")));
    }
    if kind == TemplateKind::Component {
        let users: Vec<&str> = set
            .index
            .iter()
            .filter(|(_, t)| t.composed_of.iter().any(|c| names.contains(c)))
            .map(|(n, _)| n.as_str())
            .collect();
        if !users.is_empty() {
            return fail(rejected(
                400,
                "illegal_argument_exception",
                format!(
                    "component templates [{}] cannot be removed as they are still in use by index templates [{}]",
                    names.join(", "),
                    users.join(", ")
                ),
            ));
        }
    }
    for name in &names {
        txn.del(kind.table(), &k_str(name))?;
    }
    Ok(Reply::Names(names))
}

/// Check that `aliases` can be added to the new index `index` without
/// breaking the alias rules; the rows to write, or the failure.
fn plan_new_index_aliases<T: Txn>(
    txn: &T,
    index: &str,
    aliases: &BTreeMap<String, AliasProps>,
) -> StoreResult<Result<Vec<(String, AliasRow)>, ApplyError>> {
    if aliases.is_empty() {
        return Ok(Ok(Vec::new()));
    }
    let existing = all_aliases(txn)?;
    let mut rows = Vec::with_capacity(aliases.len());
    for (alias, props) in aliases {
        if let Err(reason) = validate_alias_name(alias) {
            return Ok(Err(ApplyError::InvalidAliasName(reason)));
        }
        if alias == index || txn.exists(STREAMS_BY_NAME, &k_str(alias))? {
            return Ok(Err(ApplyError::InvalidAliasName(format!(
                "Invalid alias name [{alias}], an index exists with the same name as the alias"
            ))));
        }
        if props.is_write_index == Some(true) {
            let mut writers: Vec<String> = existing
                .iter()
                .filter(|((a, _), row)| a == alias && row.is_write_index == Some(true))
                .map(|((_, i), _)| i.clone())
                .collect();
            if !writers.is_empty() {
                writers.insert(0, index.to_string());
                return Ok(Err(ApplyError::MultipleWriteIndices {
                    alias: alias.clone(),
                    indices: writers,
                }));
            }
        }
        rows.push((alias.clone(), props.clone().into()));
    }
    Ok(Ok(rows))
}

/// Create stream `name` with `mode`, `mapping` and `aliases`, all or
/// nothing. An existing stream is returned unchanged (`created: false`).
pub(crate) fn create_index<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    mode: StreamMode,
    mapping: Option<&serde_json::Value>,
    aliases: &BTreeMap<String, AliasProps>,
    settings: &BTreeMap<String, serde_json::Value>,
) -> StoreResult<Reply> {
    if let Some(row) = live_stream(txn, name)? {
        return Ok(Reply::StreamCreated(row, false));
    }
    if super::apply_alias::alias_exists(txn, name)? {
        return fail(ApplyError::IndexNameIsAlias(name.to_string()));
    }
    let rows = match plan_new_index_aliases(txn, name, aliases)? {
        Ok(rows) => rows,
        Err(e) => return fail(e),
    };
    let mut row = create_stream_row(txn, now, name, mode, mapping.cloned())?;
    if !settings.is_empty() {
        row.settings = settings.clone();
        super::apply_data::put_stream(txn, &row)?;
    }
    for (alias, alias_row) in rows {
        txn.put(ALIASES, &k_alias(&alias, name), &alias_row)?;
        txn.mark(ALIASES_BY_INDEX, &k_alias_by_index(name, &alias))?;
    }
    Ok(Reply::StreamCreated(row, true))
}

/// Create stream `name` the way an implicit creation (a write to a
/// missing index) does: the matching templates decide the mapping and
/// aliases, and their `index.mode` overrides `fallback_mode`.
pub(crate) fn create_from_templates<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    fallback_mode: Option<StreamMode>,
) -> StoreResult<Reply> {
    let composed = template_set(txn)?.compose_for(name);
    let mode = composed
        .as_ref()
        .and_then(|c| c.mode())
        .and_then(StreamMode::parse)
        .or(fallback_mode)
        .unwrap_or(StreamMode::Log);
    let (mapping, aliases, settings) = match &composed {
        Some(c) => (
            c.canonical_mappings.clone(),
            c.aliases.clone(),
            crate::templates::stored_settings(&c.settings),
        ),
        None => (None, BTreeMap::new(), BTreeMap::new()),
    };
    match create_index(txn, now, name, mode, mapping.as_ref(), &aliases, &settings)? {
        Reply::StreamCreated(row, _) => Ok(Reply::Stream(row)),
        other => Ok(other),
    }
}
