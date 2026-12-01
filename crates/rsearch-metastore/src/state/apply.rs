//! Command dispatch. Every handler validates before it writes, so a
//! logical failure (`Reply::Err`) never leaves a partial change behind;
//! `StoreError`s abort the whole write transaction.

use super::apply_alias as alias;
use super::apply_cluster as cluster;
use super::apply_data as data;
use super::apply_template as template;
use super::command::{ApplyError, Command, Reply};
use super::txn::{StoreResult, TxnMut};

/// Apply one command at proposer time `now`.
pub(crate) fn apply<T: TxnMut>(txn: &T, now: i64, cmd: &Command) -> StoreResult<Reply> {
    let reply = match cmd {
        Command::EnsureStream { name, mode } => data::ensure_stream(txn, now, name, *mode),
        Command::UpdateStreamMapping {
            name,
            expected,
            mapping,
        } => data::update_stream_mapping(txn, now, name, expected.as_ref(), mapping),
        Command::SetStreamMode { name, mode } => data::set_stream_mode(txn, now, name, *mode),
        Command::PromoteStreamToDocument { name } => data::promote_stream_to_document(txn, now, name),
        Command::UpdateStreamSettings { names, set } => data::update_stream_settings(txn, now, names, set),
        Command::SetStreamsClosed { names, closed } => data::set_streams_closed(txn, now, names, *closed),
        Command::SetStreamRetention {
            name,
            retention_hours,
        } => data::set_stream_retention(txn, now, name, *retention_hours),
        Command::RetireStream { name } => data::retire_stream(txn, now, name),
        Command::PurgeDeletedStreams { limit } => data::purge_deleted_streams(txn, now, *limit),
        Command::StageSplit { split, publish } => data::stage_split(txn, now, split, *publish),
        Command::PublishSplit { split_id } => data::publish_split(txn, now, split_id),
        Command::SetSplitDynamicFields {
            split_id,
            dynamic_fields,
        } => data::set_split_dynamic_fields(txn, split_id, dynamic_fields),
        Command::MarkSplitsForDelete { split_ids } => {
            data::mark_splits_for_delete(txn, now, split_ids)
        }
        Command::DeleteSplits { split_ids } => data::delete_splits(txn, split_ids),
        Command::SwapSplits {
            old_split_ids,
            new_split_id,
        } => data::swap_splits(txn, now, old_split_ids, new_split_id),
        Command::MarkTombstonesApplied {
            split_id,
            through_seq,
        } => data::mark_tombstones_applied(txn, now, split_id, *through_seq),
        Command::UpsertTombstones { items } => data::upsert_tombstones(txn, now, items),
        Command::PurgeTombstones { grace_ms, limit } => {
            data::purge_tombstones(txn, now, *grace_ms, *limit)
        }
        Command::RegisterNode { id, roles, address } => {
            cluster::register_node(txn, now, id, roles, address.as_deref())
        }
        Command::TouchNodes { ids } => cluster::touch_nodes(txn, now, ids),
        Command::SetNodeDraining { id, draining } => {
            cluster::set_node_draining(txn, now, id, *draining)
        }
        Command::ExpireNodes { ids } => cluster::expire_nodes(txn, ids),
        Command::RecordLocations {
            entries,
            only_if_known,
        } => cluster::record_locations(txn, now, entries, *only_if_known),
        Command::RemoveLocations { entries } => cluster::remove_locations(txn, entries),
        Command::UpsertUser {
            username,
            password_hash,
            role,
            streams,
            admin_if_first,
        } => cluster::upsert_user(
            txn,
            now,
            username,
            password_hash,
            role,
            streams,
            *admin_if_first,
        ),
        Command::DeleteUser { username } => cluster::delete_user(txn, username),
        Command::CreateSession {
            token_hash,
            user_id,
            expires_ms,
        } => cluster::create_session(txn, now, token_hash, *user_id, *expires_ms),
        Command::CreateApiKey {
            name,
            key_hash,
            actions,
            streams,
        } => cluster::create_api_key(txn, now, name, key_hash, actions, streams),
        Command::DeleteApiKey { name } => cluster::delete_api_key(txn, name),
        Command::UpsertAlert {
            name,
            stream,
            query,
            condition_op,
            threshold,
            window_secs,
            interval_secs,
            webhook_url,
            enabled,
        } => cluster::upsert_alert(
            txn,
            now,
            cluster::AlertSpec {
                name,
                stream,
                query,
                condition_op,
                threshold: *threshold,
                window_secs: *window_secs,
                interval_secs: *interval_secs,
                webhook_url,
                enabled: *enabled,
            },
        ),
        Command::DeleteAlert { name } => cluster::delete_alert(txn, name),
        Command::RecordAlertRun {
            name,
            status,
            count,
        } => cluster::record_alert_run(txn, now, name, status, *count),
        Command::CreateRoutingRule {
            name,
            field,
            op,
            value,
            target_stream,
            copy,
        } => cluster::create_routing_rule(txn, now, name, field, op, value, target_stream, *copy),
        Command::DeleteRoutingRule { name } => cluster::delete_routing_rule(txn, name),
        Command::AliasActions { actions } => alias::alias_actions(txn, now, actions),
        Command::CreateIndex {
            name,
            mode,
            mapping,
            aliases,
            settings,
        } => template::create_index(txn, now, name, *mode, mapping.as_ref(), aliases, settings),
        Command::RolloverAlias {
            alias,
            old_index,
            new_index,
            mode,
            mapping,
            aliases,
            settings,
        } => alias::rollover_alias(
            txn,
            now,
            alias,
            old_index,
            new_index,
            *mode,
            mapping.as_ref(),
            aliases,
            settings,
        ),
        Command::PutIndexTemplate { name, template: t, create } => {
            template::put_index_template(txn, name, t, *create)
        }
        Command::PutComponentTemplate { name, template: t, create } => {
            template::put_component_template(txn, name, t, *create)
        }
        Command::PutLegacyTemplate { name, template: t, create } => {
            template::put_legacy_template(txn, name, t, *create)
        }
        Command::DeleteTemplates { kind, pattern } => template::delete_templates(txn, *kind, pattern),
        Command::CreateScroll {
            id,
            stream,
            request,
            cursor,
            total,
            expires_ms,
        } => cluster::create_scroll(
            txn,
            now,
            id,
            stream,
            request,
            cursor.as_ref(),
            total,
            *expires_ms,
        ),
        Command::AdvanceScroll {
            id,
            cursor,
            expires_ms,
        } => cluster::advance_scroll(txn, id, cursor.as_ref(), *expires_ms),
        Command::DeleteScrolls { ids } => cluster::delete_scrolls(txn, ids.as_deref()),
        Command::PurgeExpired { limit } => cluster::purge_expired(txn, now, *limit),
        Command::SetSafeMode { on } => cluster::set_safe_mode(txn, *on),
    }?;
    Ok(reply)
}

/// How long a request's reply is remembered for retry dedup.
pub(crate) const REQUEST_DEDUP_MS: i64 = 600_000;

#[derive(serde::Serialize, serde::Deserialize)]
struct StoredReply {
    created_ms: i64,
    reply: Reply,
}

/// Apply one replicated request appended in `appended_term`: fencing,
/// retry dedup, then the command.
pub(crate) fn apply_request<T: TxnMut>(
    txn: &T,
    req: &super::command::Request,
    appended_term: u64,
) -> StoreResult<Reply> {
    use super::index::k_str;
    use super::keys::KeyBuf;
    use super::tables::{REQUESTS, REQUESTS_BY_TIME};
    if let Some(id) = &req.req_id
        && let Some(stored) = txn.get::<StoredReply>(REQUESTS, &k_str(id))?
    {
        return Ok(stored.reply);
    }
    let reply = match req.fence_term {
        Some(proposed) if proposed != appended_term => Reply::Err(ApplyError::Fenced {
            proposed,
            appended: appended_term,
        }),
        _ => apply(txn, req.now_ms, &req.cmd)?,
    };
    if let Some(id) = &req.req_id {
        txn.put(
            REQUESTS,
            &k_str(id),
            &StoredReply {
                created_ms: req.now_ms,
                reply: reply.clone(),
            },
        )?;
        txn.mark(REQUESTS_BY_TIME, &KeyBuf::new().i64(req.now_ms).str(id).into_vec())?;
    }
    Ok(reply)
}

/// Shorthand for a logical failure.
pub(crate) fn fail(e: ApplyError) -> StoreResult<Reply> {
    Ok(Reply::Err(e))
}
