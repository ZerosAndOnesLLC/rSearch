//! Apply handlers for aliases. One `AliasActions` command is one
//! `POST /_aliases` request: the actions run in order against an
//! in-memory copy of the alias table, the result is validated, and only
//! then is the difference written, so a failed request changes nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use super::apply::fail;
use super::apply_data::retire_stream;
use super::command::{ApplyError, Reply};
use super::keys::{KeyBuf, KeyReader};
use super::rows::{AliasRow, decode};
use super::tables::{ALIASES, ALIASES_BY_INDEX, STREAMS_BY_NAME};
use super::txn::{StoreResult, Txn, TxnMut};
use crate::types::{AliasAction, AliasProps, StreamMode, glob_matches};

pub(crate) fn k_alias(alias: &str, index: &str) -> Vec<u8> {
    KeyBuf::new().str(alias).str(index).into_vec()
}

pub(crate) fn k_alias_by_index(index: &str, alias: &str) -> Vec<u8> {
    KeyBuf::new().str(index).str(alias).into_vec()
}

/// Every (alias, index) row, in key order.
pub(crate) fn all_aliases<T: Txn>(txn: &T) -> StoreResult<BTreeMap<(String, String), AliasRow>> {
    let mut out = BTreeMap::new();
    txn.scan(ALIASES, Bound::Unbounded, Bound::Unbounded, &mut |k, v| {
        let mut r = KeyReader::new(k);
        let alias = r.str()?;
        let index = r.str()?;
        out.insert((alias, index), decode(v)?);
        Ok(true)
    })?;
    Ok(out)
}

/// Whether any index carries an alias called `name`.
pub(crate) fn alias_exists<T: Txn>(txn: &T, name: &str) -> StoreResult<bool> {
    txn.any_with_prefix(ALIASES, &KeyBuf::new().str(name).into_vec())
}

/// Drop every alias of `index` (the index is being deleted).
pub(crate) fn drop_index_aliases<T: TxnMut>(txn: &T, index: &str) -> StoreResult<()> {
    let mut aliases = Vec::new();
    txn.scan_prefix(ALIASES_BY_INDEX, &KeyBuf::new().str(index).into_vec(), &mut |k, _| {
        let mut r = KeyReader::new(k);
        r.str()?;
        aliases.push(r.str()?);
        Ok(true)
    })?;
    for alias in aliases {
        txn.del(ALIASES, &k_alias(&alias, index))?;
        txn.del(ALIASES_BY_INDEX, &k_alias_by_index(index, &alias))?;
    }
    Ok(())
}

fn live_names<T: Txn>(txn: &T) -> StoreResult<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    txn.scan(STREAMS_BY_NAME, Bound::Unbounded, Bound::Unbounded, &mut |k, _| {
        out.insert(KeyReader::new(k).str()?);
        Ok(true)
    })?;
    Ok(out)
}

/// OpenSearch's alias-name rules (`MetadataCreateIndexService`).
pub fn validate_alias_name(name: &str) -> Result<(), String> {
    const BAD: &[char] = &[' ', '"', '*', '\\', '<', '|', ',', '>', '/', '?'];
    if name.is_empty() {
        return Err("Invalid alias name []: must not be empty".to_string());
    }
    if name.starts_with(['_', '-', '+']) {
        return Err(format!(
            "Invalid alias name [{name}]: must not start with '_', '-', or '+'"
        ));
    }
    if name.contains(BAD) {
        return Err(format!(
            "Invalid alias name [{name}]: must not contain the following characters \
             [ , \", *, \\, <, |, ,, >, /, ?]"
        ));
    }
    if name == "." || name == ".." {
        return Err(format!("Invalid alias name [{name}]: must not be '.' or '..'"));
    }
    Ok(())
}

/// Expand index names/globs against the live indices. A concrete name
/// that does not exist, or a glob that matches nothing, is an error.
fn expand_indices(patterns: &[String], live: &BTreeSet<String>) -> Result<Vec<String>, ApplyError> {
    let mut out: Vec<String> = Vec::new();
    for p in patterns {
        let before = out.len();
        if p.contains('*') {
            out.extend(live.iter().filter(|n| glob_matches(p, n)).cloned());
        } else if live.contains(p) {
            out.push(p.clone());
        }
        if out.len() == before {
            return Err(ApplyError::IndexNotFound(p.clone()));
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

pub(crate) fn alias_actions<T: TxnMut>(
    txn: &T,
    now: i64,
    actions: &[AliasAction],
) -> StoreResult<Reply> {
    if actions.is_empty() {
        return fail(ApplyError::Invalid("No action specified".to_string()));
    }
    let original = all_aliases(txn)?;
    let mut table = original.clone();
    let mut live = live_names(txn)?;
    let mut retire: Vec<String> = Vec::new();
    for action in actions {
        match action {
            AliasAction::Add {
                indices,
                aliases,
                props,
            } => {
                let indices = match expand_indices(indices, &live) {
                    Ok(v) => v,
                    Err(e) => return fail(e),
                };
                for alias in aliases {
                    if let Err(reason) = validate_alias_name(alias) {
                        return fail(ApplyError::InvalidAliasName(reason));
                    }
                    if live.contains(alias) {
                        return fail(ApplyError::InvalidAliasName(format!(
                            "Invalid alias name [{alias}], an index exists with the same name as the alias"
                        )));
                    }
                    for index in &indices {
                        table.insert((alias.clone(), index.clone()), props.clone().into());
                    }
                }
            }
            AliasAction::Remove {
                indices,
                aliases,
                must_exist,
            } => {
                let indices = match expand_indices(indices, &live) {
                    Ok(v) => v,
                    Err(e) => return fail(e),
                };
                for pattern in aliases {
                    let hits: Vec<(String, String)> = table
                        .keys()
                        .filter(|(a, i)| glob_matches(pattern, a) && indices.contains(i))
                        .cloned()
                        .collect();
                    if hits.is_empty() {
                        if *must_exist == Some(false) {
                            continue;
                        }
                        return fail(ApplyError::AliasesMissing(pattern.clone()));
                    }
                    for key in hits {
                        table.remove(&key);
                    }
                }
            }
            AliasAction::RemoveIndex { indices } => {
                let indices = match expand_indices(indices, &live) {
                    Ok(v) => v,
                    Err(e) => return fail(e),
                };
                for index in indices {
                    table.retain(|(_, i), _| *i != index);
                    live.remove(&index);
                    retire.push(index);
                }
            }
        }
    }
    // At most one write index per alias.
    let mut writers: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for ((alias, index), row) in &table {
        if row.is_write_index == Some(true) {
            writers.entry(alias.as_str()).or_default().push(index.clone());
        }
    }
    if let Some((alias, indices)) = writers.into_iter().find(|(_, v)| v.len() > 1) {
        return fail(ApplyError::MultipleWriteIndices {
            alias: alias.to_string(),
            indices,
        });
    }
    // Validated: write the difference.
    for (alias, index) in original.keys() {
        if !table.contains_key(&(alias.clone(), index.clone())) {
            txn.del(ALIASES, &k_alias(alias, index))?;
            txn.del(ALIASES_BY_INDEX, &k_alias_by_index(index, alias))?;
        }
    }
    for ((alias, index), row) in &table {
        if original.get(&(alias.clone(), index.clone())) != Some(row) {
            txn.put(ALIASES, &k_alias(alias, index), row)?;
            txn.mark(ALIASES_BY_INDEX, &k_alias_by_index(index, alias))?;
        }
    }
    for index in &retire {
        // Existence was checked above; nothing in between can remove it.
        if let Reply::Err(e) = retire_stream(txn, now, index)? {
            return Err(super::txn::StoreError::Io(std::io::Error::other(format!(
                "retire during alias actions: {e}"
            ))));
        }
    }
    Ok(Reply::Names(retire))
}

/// The index writes through `alias` land in: the one marked
/// `is_write_index: true`, else its only index unless that one is
/// marked `false`. `rows` are the alias's (index, row) pairs.
pub(crate) fn write_index_of<'a>(rows: &'a [(String, AliasRow)]) -> Option<&'a str> {
    if let Some((index, _)) = rows.iter().find(|(_, r)| r.is_write_index == Some(true)) {
        return Some(index);
    }
    match rows {
        [(index, row)] if row.is_write_index != Some(false) => Some(index),
        _ => None,
    }
}

fn rejected(reason: String) -> ApplyError {
    ApplyError::Rejected {
        status: 400,
        error_type: "illegal_argument_exception".to_string(),
        reason,
    }
}

/// `POST /{alias}/_rollover`: create `new_index` and hand it the alias's
/// write role, in one step. An explicit write index keeps the alias
/// with `is_write_index: false`; an implicit one (an alias's only
/// index) loses the alias, as in OpenSearch.
#[allow(clippy::too_many_arguments)]
pub(crate) fn rollover_alias<T: TxnMut>(
    txn: &T,
    now: i64,
    alias: &str,
    old_index: &str,
    new_index: &str,
    mode: StreamMode,
    mapping: Option<&serde_json::Value>,
    aliases: &BTreeMap<String, AliasProps>,
    settings: &BTreeMap<String, serde_json::Value>,
) -> StoreResult<Reply> {
    let rows: Vec<(String, AliasRow)> = all_aliases(txn)?
        .into_iter()
        .filter(|((a, _), _)| a == alias)
        .map(|((_, index), row)| (index, row))
        .collect();
    if rows.is_empty() {
        return fail(rejected(format!("rollover target [{alias}] does not exist")));
    }
    if write_index_of(&rows) != Some(old_index) {
        return fail(rejected(format!(
            "rollover target [{alias}] does not point to a write index"
        )));
    }
    if super::apply_data::live_stream(txn, new_index)?.is_some() {
        return fail(ApplyError::Rejected {
            status: 400,
            error_type: "resource_already_exists_exception".to_string(),
            reason: format!("index [{new_index}] already exists"),
        });
    }
    // The rolled alias is set below; a body/template copy of it must not
    // race it into a second write index.
    let mut extra = aliases.clone();
    extra.remove(alias);
    let created = super::apply_template::create_index(txn, now, new_index, mode, mapping, &extra, settings)?;
    if let Reply::Err(e) = created {
        return Ok(Reply::Err(e));
    }
    let old_row = rows
        .iter()
        .find(|(index, _)| index == old_index)
        .map(|(_, row)| row.clone())
        .expect("write index is one of the alias rows");
    let mut new_row = old_row.clone();
    if old_row.is_write_index == Some(true) {
        let mut demoted = old_row;
        demoted.is_write_index = Some(false);
        txn.put(ALIASES, &k_alias(alias, old_index), &demoted)?;
        new_row.is_write_index = Some(true);
    } else {
        txn.del(ALIASES, &k_alias(alias, old_index))?;
        txn.del(ALIASES_BY_INDEX, &k_alias_by_index(old_index, alias))?;
    }
    txn.put(ALIASES, &k_alias(alias, new_index), &new_row)?;
    txn.mark(ALIASES_BY_INDEX, &k_alias_by_index(new_index, alias))?;
    Ok(created)
}
