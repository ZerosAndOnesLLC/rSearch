//! Apply handlers for nodes, placement, auth, alerts, routing rules and
//! scroll contexts.

use std::collections::BTreeSet;

use super::apply::fail;
use super::command::{ApplyError, LocationEntry, Reply};
use super::index::{holders_of, k_id, k_location, k_str, next_id, write_location};
use super::keys::{KeyBuf, KeyReader};
use super::rows::{
    AlertRow, ApiKeyRow, LocationRow, NodeRow, RoutingRuleRow, ScrollRow, SessionRow, UserRow,
};
use super::tables::*;
use super::txn::{StoreResult, Txn, TxnMut};

// ---- nodes ----

pub(crate) fn register_node<T: TxnMut>(
    txn: &T,
    now: i64,
    id: &str,
    roles: &[String],
    address: Option<&str>,
) -> StoreResult<Reply> {
    let row = match txn.get::<NodeRow>(NODES, &k_str(id))? {
        Some(mut row) => {
            row.roles = roles.to_vec();
            row.address = address.map(str::to_string);
            row.last_seen_ms = now;
            row
        }
        None => NodeRow {
            id: id.to_string(),
            roles: roles.to_vec(),
            address: address.map(str::to_string),
            started_ms: now,
            last_seen_ms: now,
            draining: false,
            draining_since_ms: None,
        },
    };
    txn.put(NODES, &k_str(id), &row)?;
    Ok(Reply::Bool(row.draining))
}

pub(crate) fn touch_nodes<T: TxnMut>(txn: &T, now: i64, ids: &[String]) -> StoreResult<Reply> {
    let mut n = 0;
    for id in ids {
        if let Some(mut row) = txn.get::<NodeRow>(NODES, &k_str(id))? {
            row.last_seen_ms = row.last_seen_ms.max(now);
            txn.put(NODES, &k_str(id), &row)?;
            n += 1;
        }
    }
    Ok(Reply::Count(n))
}

pub(crate) fn set_node_draining<T: TxnMut>(
    txn: &T,
    now: i64,
    id: &str,
    draining: bool,
) -> StoreResult<Reply> {
    let Some(mut row) = txn.get::<NodeRow>(NODES, &k_str(id))? else {
        return Ok(Reply::Bool(false));
    };
    row.draining_since_ms = match (draining, row.draining) {
        (false, _) => None,
        (true, true) => row.draining_since_ms,
        (true, false) => Some(now),
    };
    row.draining = draining;
    txn.put(NODES, &k_str(id), &row)?;
    Ok(Reply::Bool(true))
}

/// Keys recorded on `node`.
fn keys_on_node<T: Txn>(txn: &T, node: &str) -> StoreResult<Vec<String>> {
    let mut keys = Vec::new();
    let p = KeyBuf::new().str(node).into_vec();
    txn.scan_prefix(LOCATIONS_BY_NODE, &p, &mut |k, _| {
        let mut r = KeyReader::new(k);
        r.str()?;
        keys.push(r.str()?);
        Ok(true)
    })?;
    Ok(keys)
}

pub(crate) fn expire_nodes<T: TxnMut>(txn: &T, ids: &[String]) -> StoreResult<Reply> {
    let mut expired: BTreeSet<&str> = BTreeSet::new();
    for id in ids {
        if txn.del(NODES, &k_str(id))? {
            expired.insert(id.as_str());
        }
    }
    // Purge an expired node's rows only where a copy survives on a node
    // that is still registered: a key's last copies stay visible as
    // 0-live-holders, and a rejoining node revives them by re-registering.
    for node in &expired {
        for key in keys_on_node(txn, node)? {
            let mut survivor = false;
            for (holder, _) in holders_of(txn, &key)? {
                if !expired.contains(holder.as_str()) && txn.exists(NODES, &k_str(&holder))? {
                    survivor = true;
                    break;
                }
            }
            if survivor {
                write_location(txn, &key, node, None)?;
            }
        }
    }
    Ok(Reply::Count(expired.len() as u64))
}

// ---- placement ----

pub(crate) fn record_locations<T: TxnMut>(
    txn: &T,
    now: i64,
    entries: &[LocationEntry],
    only_if_known: bool,
) -> StoreResult<Reply> {
    let mut out = Vec::with_capacity(entries.len());
    for e in entries {
        if only_if_known && !txn.exists(KEY_SUMMARY, &k_str(&e.storage_key))? {
            out.push(None);
            continue;
        }
        let existing: Option<LocationRow> =
            txn.get(LOCATIONS, &k_location(&e.storage_key, &e.node_id))?;
        let row = LocationRow {
            size_bytes: e.size_bytes,
            created_ms: existing.as_ref().map_or(now, |r| r.created_ms),
        };
        write_location(txn, &e.storage_key, &e.node_id, Some(&row))?;
        out.push(Some(existing.is_none()));
    }
    Ok(Reply::Inserted(out))
}

pub(crate) fn remove_locations<T: TxnMut>(
    txn: &T,
    entries: &[(String, Option<String>)],
) -> StoreResult<Reply> {
    let mut n = 0;
    for (key, node) in entries {
        let nodes: Vec<String> = match node {
            Some(node) => vec![node.clone()],
            None => holders_of(txn, key)?.into_iter().map(|(n, _)| n).collect(),
        };
        for node in nodes {
            if txn.exists(LOCATIONS, &k_location(key, &node))? {
                write_location(txn, key, &node, None)?;
                n += 1;
            }
        }
    }
    Ok(Reply::Count(n))
}

// ---- users & sessions ----

pub(crate) fn user_by_name<T: Txn>(txn: &T, username: &str) -> StoreResult<Option<UserRow>> {
    let Some(raw) = txn.get_raw(USERS_BY_NAME, &k_str(username))? else {
        return Ok(None);
    };
    txn.get(USERS, &k_id(KeyReader::new(&raw).u64()?))
}

pub(crate) fn upsert_user<T: TxnMut>(
    txn: &T,
    now: i64,
    username: &str,
    password_hash: &str,
    role: &str,
    streams: &[String],
    admin_if_first: bool,
) -> StoreResult<Reply> {
    let first = !txn.any_with_prefix(USERS, &[])?;
    let role = if first && admin_if_first { "admin" } else { role };
    if !matches!(role, "admin" | "user") {
        return fail(ApplyError::Invalid("role must be 'admin' or 'user'".into()));
    }
    let row = match user_by_name(txn, username)? {
        Some(mut row) => {
            row.password_hash = password_hash.to_string();
            row.role = role.to_string();
            row.streams = streams.to_vec();
            row
        }
        None => {
            let id = next_id(txn, "user")?;
            txn.put_raw(USERS_BY_NAME, &k_str(username), &id.to_be_bytes())?;
            UserRow {
                id,
                username: username.to_string(),
                password_hash: password_hash.to_string(),
                role: role.to_string(),
                streams: streams.to_vec(),
                created_ms: now,
            }
        }
    };
    txn.put(USERS, &k_id(row.id), &row)?;
    Ok(Reply::User(row, first))
}

fn delete_session<T: TxnMut>(txn: &T, token_hash: &str) -> StoreResult<bool> {
    let Some(s) = txn.get::<SessionRow>(SESSIONS, &k_str(token_hash))? else {
        return Ok(false);
    };
    txn.del(SESSIONS, &k_str(token_hash))?;
    txn.del(
        SESSIONS_BY_USER,
        &KeyBuf::new().u64(s.user_id).str(token_hash).into_vec(),
    )?;
    txn.del(
        SESSIONS_BY_EXPIRY,
        &KeyBuf::new().i64(s.expires_ms).str(token_hash).into_vec(),
    )?;
    Ok(true)
}

pub(crate) fn delete_user<T: TxnMut>(txn: &T, username: &str) -> StoreResult<Reply> {
    let Some(user) = user_by_name(txn, username)? else {
        return Ok(Reply::Bool(false));
    };
    let mut tokens = Vec::new();
    let p = KeyBuf::new().u64(user.id).into_vec();
    txn.scan_prefix(SESSIONS_BY_USER, &p, &mut |k, _| {
        let mut r = KeyReader::new(k);
        r.u64()?;
        tokens.push(r.str()?);
        Ok(true)
    })?;
    for t in tokens {
        delete_session(txn, &t)?;
    }
    txn.del(USERS, &k_id(user.id))?;
    txn.del(USERS_BY_NAME, &k_str(username))?;
    Ok(Reply::Bool(true))
}

/// Sessions expiring before `now` (strictly), up to `limit`.
fn purge_sessions<T: TxnMut>(txn: &T, now: i64, limit: u64) -> StoreResult<u64> {
    let hi = KeyBuf::new().i64(now).into_vec();
    let mut tokens = Vec::new();
    txn.scan(
        SESSIONS_BY_EXPIRY,
        std::ops::Bound::Unbounded,
        std::ops::Bound::Excluded(hi.as_slice()),
        &mut |k, _| {
            let mut r = KeyReader::new(k);
            r.i64()?;
            tokens.push(r.str()?);
            Ok((tokens.len() as u64) < limit)
        },
    )?;
    for t in &tokens {
        delete_session(txn, t)?;
    }
    Ok(tokens.len() as u64)
}

pub(crate) fn create_session<T: TxnMut>(
    txn: &T,
    now: i64,
    token_hash: &str,
    user_id: i64,
    expires_ms: i64,
) -> StoreResult<Reply> {
    if user_id < 0 || !txn.exists(USERS, &k_id(user_id as u64))? {
        return fail(ApplyError::Invalid(format!("no user with id {user_id}")));
    }
    if txn.exists(SESSIONS, &k_str(token_hash))? {
        return fail(ApplyError::Conflict("session token exists".into()));
    }
    let row = SessionRow {
        user_id: user_id as u64,
        expires_ms,
        created_ms: now,
    };
    txn.put(SESSIONS, &k_str(token_hash), &row)?;
    txn.mark(
        SESSIONS_BY_USER,
        &KeyBuf::new().u64(row.user_id).str(token_hash).into_vec(),
    )?;
    txn.mark(
        SESSIONS_BY_EXPIRY,
        &KeyBuf::new().i64(expires_ms).str(token_hash).into_vec(),
    )?;
    // Opportunistic cleanup, bounded.
    purge_sessions(txn, now, 1_000)?;
    Ok(Reply::Unit)
}

// ---- api keys ----

pub(crate) fn api_key_by_name<T: Txn>(txn: &T, name: &str) -> StoreResult<Option<ApiKeyRow>> {
    let Some(raw) = txn.get_raw(API_KEYS_BY_NAME, &k_str(name))? else {
        return Ok(None);
    };
    txn.get(API_KEYS, &k_id(KeyReader::new(&raw).u64()?))
}

pub(crate) fn create_api_key<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    key_hash: &str,
    actions: &[String],
    streams: &[String],
) -> StoreResult<Reply> {
    let existing = api_key_by_name(txn, name)?;
    if let Some(raw) = txn.get_raw(API_KEYS_BY_HASH, &k_str(key_hash))? {
        let owner = KeyReader::new(&raw).u64()?;
        if existing.as_ref().is_none_or(|e| e.id != owner) {
            return fail(ApplyError::Conflict("api key hash already in use".into()));
        }
    }
    let row = match existing {
        Some(mut row) => {
            txn.del(API_KEYS_BY_HASH, &k_str(&row.key_hash))?;
            row.key_hash = key_hash.to_string();
            row.actions = actions.to_vec();
            row.streams = streams.to_vec();
            row
        }
        None => {
            let id = next_id(txn, "api_key")?;
            txn.put_raw(API_KEYS_BY_NAME, &k_str(name), &id.to_be_bytes())?;
            ApiKeyRow {
                id,
                name: name.to_string(),
                key_hash: key_hash.to_string(),
                actions: actions.to_vec(),
                streams: streams.to_vec(),
                created_ms: now,
            }
        }
    };
    txn.put_raw(API_KEYS_BY_HASH, &k_str(key_hash), &row.id.to_be_bytes())?;
    txn.put(API_KEYS, &k_id(row.id), &row)?;
    Ok(Reply::ApiKey(row))
}

pub(crate) fn delete_api_key<T: TxnMut>(txn: &T, name: &str) -> StoreResult<Reply> {
    let Some(row) = api_key_by_name(txn, name)? else {
        return Ok(Reply::Bool(false));
    };
    txn.del(API_KEYS, &k_id(row.id))?;
    txn.del(API_KEYS_BY_NAME, &k_str(name))?;
    txn.del(API_KEYS_BY_HASH, &k_str(&row.key_hash))?;
    Ok(Reply::Bool(true))
}

// ---- alerts ----

pub(crate) struct AlertSpec<'a> {
    pub name: &'a str,
    pub stream: &'a str,
    pub query: &'a serde_json::Value,
    pub condition_op: &'a str,
    pub threshold: i64,
    pub window_secs: i64,
    pub interval_secs: i64,
    pub webhook_url: &'a str,
    pub enabled: bool,
}

pub(crate) fn alert_by_name<T: Txn>(txn: &T, name: &str) -> StoreResult<Option<AlertRow>> {
    let Some(raw) = txn.get_raw(ALERTS_BY_NAME, &k_str(name))? else {
        return Ok(None);
    };
    txn.get(ALERTS, &k_id(KeyReader::new(&raw).u64()?))
}

pub(crate) fn upsert_alert<T: TxnMut>(txn: &T, now: i64, a: AlertSpec<'_>) -> StoreResult<Reply> {
    if !matches!(a.condition_op, "gt" | "lt") {
        return fail(ApplyError::Invalid("condition_op must be 'gt' or 'lt'".into()));
    }
    let mut row = match alert_by_name(txn, a.name)? {
        Some(row) => row,
        None => {
            let id = next_id(txn, "alert")?;
            txn.put_raw(ALERTS_BY_NAME, &k_str(a.name), &id.to_be_bytes())?;
            AlertRow {
                id,
                name: a.name.to_string(),
                stream: String::new(),
                query: serde_json::json!({}),
                condition_op: String::new(),
                threshold: 0,
                window_secs: 0,
                interval_secs: 0,
                webhook_url: String::new(),
                enabled: true,
                last_run_ms: None,
                last_status: None,
                last_count: None,
                created_ms: now,
            }
        }
    };
    row.stream = a.stream.to_string();
    row.query = a.query.clone();
    row.condition_op = a.condition_op.to_string();
    row.threshold = a.threshold;
    row.window_secs = a.window_secs;
    row.interval_secs = a.interval_secs;
    row.webhook_url = a.webhook_url.to_string();
    row.enabled = a.enabled;
    txn.put(ALERTS, &k_id(row.id), &row)?;
    Ok(Reply::Alert(row))
}

pub(crate) fn delete_alert<T: TxnMut>(txn: &T, name: &str) -> StoreResult<Reply> {
    let Some(row) = alert_by_name(txn, name)? else {
        return Ok(Reply::Bool(false));
    };
    txn.del(ALERTS, &k_id(row.id))?;
    txn.del(ALERTS_BY_NAME, &k_str(name))?;
    Ok(Reply::Bool(true))
}

pub(crate) fn record_alert_run<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    status: &str,
    count: Option<i64>,
) -> StoreResult<Reply> {
    if let Some(mut row) = alert_by_name(txn, name)? {
        row.last_run_ms = Some(now);
        row.last_status = Some(status.to_string());
        row.last_count = count;
        txn.put(ALERTS, &k_id(row.id), &row)?;
    }
    Ok(Reply::Unit)
}

// ---- routing rules ----

pub(crate) fn rule_by_name<T: Txn>(txn: &T, name: &str) -> StoreResult<Option<RoutingRuleRow>> {
    let Some(raw) = txn.get_raw(RULES_BY_NAME, &k_str(name))? else {
        return Ok(None);
    };
    txn.get(RULES, &k_id(KeyReader::new(&raw).u64()?))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_routing_rule<T: TxnMut>(
    txn: &T,
    now: i64,
    name: &str,
    field: &str,
    op: &str,
    value: &str,
    target_stream: &str,
    copy: bool,
) -> StoreResult<Reply> {
    if !matches!(op, "eq" | "contains" | "exists") {
        return fail(ApplyError::Invalid(format!(
            "invalid op '{op}' (expected eq, contains, or exists)"
        )));
    }
    let (id, created_ms) = match rule_by_name(txn, name)? {
        Some(row) => (row.id, row.created_ms),
        None => {
            let id = next_id(txn, "routing_rule")?;
            txn.put_raw(RULES_BY_NAME, &k_str(name), &id.to_be_bytes())?;
            (id, now)
        }
    };
    let row = RoutingRuleRow {
        id,
        name: name.to_string(),
        field: field.to_string(),
        op: op.to_string(),
        value: value.to_string(),
        target_stream: target_stream.to_string(),
        copy,
        created_ms,
    };
    txn.put(RULES, &k_id(id), &row)?;
    Ok(Reply::Rule(row))
}

pub(crate) fn delete_routing_rule<T: TxnMut>(txn: &T, name: &str) -> StoreResult<Reply> {
    let Some(row) = rule_by_name(txn, name)? else {
        return Ok(Reply::Bool(false));
    };
    txn.del(RULES, &k_id(row.id))?;
    txn.del(RULES_BY_NAME, &k_str(name))?;
    Ok(Reply::Bool(true))
}

// ---- scrolls ----

fn put_scroll<T: TxnMut>(txn: &T, id: &str, old: Option<&ScrollRow>, new: &ScrollRow) -> StoreResult<()> {
    if let Some(o) = old {
        txn.del(SCROLLS_BY_EXPIRY, &KeyBuf::new().i64(o.expires_ms).str(id).into_vec())?;
    }
    txn.put(SCROLLS, &k_str(id), new)?;
    txn.mark(SCROLLS_BY_EXPIRY, &KeyBuf::new().i64(new.expires_ms).str(id).into_vec())
}

fn delete_scroll<T: TxnMut>(txn: &T, id: &str) -> StoreResult<bool> {
    let Some(row) = txn.get::<ScrollRow>(SCROLLS, &k_str(id))? else {
        return Ok(false);
    };
    txn.del(SCROLLS, &k_str(id))?;
    txn.del(SCROLLS_BY_EXPIRY, &KeyBuf::new().i64(row.expires_ms).str(id).into_vec())?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_scroll<T: TxnMut>(
    txn: &T,
    now: i64,
    id: &str,
    stream: &str,
    request: &serde_json::Value,
    cursor: Option<&serde_json::Value>,
    total: &serde_json::Value,
    expires_ms: i64,
) -> StoreResult<Reply> {
    // Scroll ids are random; an existing one is a retried proposal.
    if txn.exists(SCROLLS, &k_str(id))? {
        return Ok(Reply::Unit);
    }
    let row = ScrollRow {
        stream: stream.to_string(),
        request: request.clone(),
        cursor: cursor.cloned(),
        total: total.clone(),
        created_ms: now,
        expires_ms,
    };
    put_scroll(txn, id, None, &row)?;
    Ok(Reply::Unit)
}

pub(crate) fn advance_scroll<T: TxnMut>(
    txn: &T,
    id: &str,
    cursor: Option<&serde_json::Value>,
    expires_ms: Option<i64>,
) -> StoreResult<Reply> {
    let Some(old) = txn.get::<ScrollRow>(SCROLLS, &k_str(id))? else {
        return Ok(Reply::Unit);
    };
    let mut new = old.clone();
    if let Some(c) = cursor {
        new.cursor = Some(c.clone());
    }
    if let Some(e) = expires_ms {
        new.expires_ms = e;
    }
    put_scroll(txn, id, Some(&old), &new)?;
    Ok(Reply::Unit)
}

pub(crate) fn delete_scrolls<T: TxnMut>(txn: &T, ids: Option<&[String]>) -> StoreResult<Reply> {
    let ids: Vec<String> = match ids {
        Some(ids) => ids.to_vec(),
        None => {
            let mut all = Vec::new();
            txn.scan(
                SCROLLS,
                std::ops::Bound::Unbounded,
                std::ops::Bound::Unbounded,
                &mut |k, _| {
                    all.push(KeyReader::new(k).str()?);
                    Ok(true)
                },
            )?;
            all
        }
    };
    let mut n = 0;
    for id in ids {
        if delete_scroll(txn, &id)? {
            n += 1;
        }
    }
    Ok(Reply::Count(n))
}

/// Forget remembered request replies older than the dedup window.
fn purge_requests<T: TxnMut>(txn: &T, now: i64, limit: u64) -> StoreResult<u64> {
    let hi = KeyBuf::new()
        .i64(now.saturating_sub(super::apply::REQUEST_DEDUP_MS))
        .into_vec();
    let mut ids = Vec::new();
    txn.scan(
        REQUESTS_BY_TIME,
        std::ops::Bound::Unbounded,
        std::ops::Bound::Excluded(hi.as_slice()),
        &mut |k, _| {
            ids.push(k.to_vec());
            Ok((ids.len() as u64) < limit)
        },
    )?;
    for k in &ids {
        let mut r = KeyReader::new(k);
        r.i64()?;
        let id = r.str()?;
        txn.del(REQUESTS, &k_str(&id))?;
        txn.del(REQUESTS_BY_TIME, k)?;
    }
    Ok(ids.len() as u64)
}

pub(crate) fn purge_expired<T: TxnMut>(txn: &T, now: i64, limit: u64) -> StoreResult<Reply> {
    purge_requests(txn, now, limit)?;
    let mut n = purge_sessions(txn, now, limit)?;
    // Scroll contexts expire at `expires_ms <= now`.
    let hi = KeyBuf::new().i64(now.saturating_add(1)).into_vec();
    let mut ids = Vec::new();
    txn.scan(
        SCROLLS_BY_EXPIRY,
        std::ops::Bound::Unbounded,
        std::ops::Bound::Excluded(hi.as_slice()),
        &mut |k, _| {
            let mut r = KeyReader::new(k);
            r.i64()?;
            ids.push(r.str()?);
            Ok((ids.len() as u64) < limit)
        },
    )?;
    for id in &ids {
        delete_scroll(txn, id)?;
    }
    n += ids.len() as u64;
    Ok(Reply::Count(n))
}

// ---- safe mode ----

/// META key of the restore safe-mode flag.
pub(crate) const KEY_SAFE_MODE: &[u8] = b"safe_mode";

pub(crate) fn set_safe_mode<T: TxnMut>(txn: &T, on: bool) -> StoreResult<Reply> {
    if on {
        txn.put_raw(META, KEY_SAFE_MODE, b"1")?;
    } else {
        txn.del(META, KEY_SAFE_MODE)?;
    }
    Ok(Reply::Unit)
}

pub(crate) fn safe_mode<T: Txn>(txn: &T) -> StoreResult<bool> {
    txn.exists(META, KEY_SAFE_MODE)
}
