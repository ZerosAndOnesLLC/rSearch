//! The replicated command log: every metastore mutation is one
//! [`Command`] wrapped in a [`Request`], applied atomically by the state
//! machine. Apply is deterministic: it never reads a clock (the proposer
//! stamps `now_ms`) and never consults anything but the state itself.

use serde::{Deserialize, Serialize};

use super::rows::{AlertRow, ApiKeyRow, RoutingRuleRow, StreamRow, UserRow};
use super::apply_template::TemplateKind;
use crate::templates::{ComponentTemplate, IndexTemplate, LegacyTemplate};
use crate::types::{AliasAction, AliasProps, StreamMode};

/// A Raft log payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Request {
    /// Wall-clock millis on the proposer when the command was proposed.
    pub now_ms: i64,
    /// Control-plane fencing: the Raft term of the leadership the proposer
    /// acted under. Apply rejects the command with [`ApplyError::Fenced`]
    /// unless the entry was appended in that same term, so work started
    /// by a deposed leader can never commit through a newer one.
    pub fence_term: Option<u64>,
    /// The mutation.
    pub cmd: Command,
    /// Idempotency key: one per logical write, reused by its retries. A
    /// retried proposal whose first attempt committed (the outcome was
    /// unknown after a leader change) gets the first attempt's reply
    /// instead of being applied twice.
    #[serde(default)]
    pub req_id: Option<String>,
}

impl std::fmt::Display for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.cmd.name())
    }
}

/// Owned split registration (see `NewSplit`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SplitSpec {
    /// Globally unique split identifier.
    pub split_id: String,
    /// Owning stream id.
    pub stream_id: i64,
    /// Object key in storage.
    pub storage_key: String,
    /// Documents in the split.
    pub doc_count: i64,
    /// Split file size.
    pub size_bytes: i64,
    /// Earliest document timestamp, epoch millis.
    pub time_start_millis: i64,
    /// Latest document timestamp, epoch millis.
    pub time_end_millis: i64,
    /// Footer metadata length.
    pub footer_len: i64,
    /// Building node id.
    pub created_by: Option<String>,
    /// Lowest `_seq`.
    pub seq_min: Option<i64>,
    /// Highest `_seq`.
    pub seq_max: Option<i64>,
    /// Highest tombstone seq applied while building.
    pub tombstone_seq_applied: i64,
    /// Split layout version.
    pub schema_version: i32,
    /// Unmapped field inventory.
    pub dynamic_fields: Option<serde_json::Value>,
}

/// One placement row to record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct LocationEntry {
    /// Object key.
    pub storage_key: String,
    /// Holder node.
    pub node_id: String,
    /// Object size.
    pub size_bytes: i64,
}

/// One tombstone to upsert.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TombstoneEntry {
    /// Stream id.
    pub stream_id: i64,
    /// Document id.
    pub doc_id: String,
    /// Hide versions below this.
    pub before_seq: i64,
}

/// Every metastore mutation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(missing_docs)]
pub(crate) enum Command {
    // ---- streams ----
    EnsureStream { name: String, mode: Option<StreamMode> },
    /// `expected: None` = unconditional replace (StreamNotFound if absent);
    /// `Some` = compare-and-set, replying `Bool(false)` on mismatch.
    UpdateStreamMapping {
        name: String,
        expected: Option<serde_json::Value>,
        mapping: serde_json::Value,
    },
    SetStreamMode { name: String, mode: StreamMode },
    /// Switch a log-mode stream to document mode whatever it holds (the
    /// first `_id` write, Phase 16.0). Idempotent: `Bool(true)` when it
    /// changed the mode, `Bool(false)` when the stream already was one.
    PromoteStreamToDocument { name: String },
    /// `PUT /{index}/_settings`: set (Some) or reset (None) flat
    /// `index.*` settings on every named stream, all or none.
    UpdateStreamSettings {
        names: Vec<String>,
        set: std::collections::BTreeMap<String, Option<serde_json::Value>>,
    },
    /// `_close` / `_open`; replies the names whose state changed.
    SetStreamsClosed { names: Vec<String>, closed: bool },
    SetStreamRetention { name: String, retention_hours: Option<i32> },
    RetireStream { name: String },
    PurgeDeletedStreams { limit: u64 },

    // ---- splits ----
    /// Register a split; with `publish` it goes straight to `published`
    /// (ingest: the object is already durable in storage).
    StageSplit { split: SplitSpec, publish: bool },
    PublishSplit { split_id: String },
    SetSplitDynamicFields { split_id: String, dynamic_fields: serde_json::Value },
    MarkSplitsForDelete { split_ids: Vec<String> },
    DeleteSplits { split_ids: Vec<String> },
    /// Publish a merged split and retire its sources, only if every source
    /// is still `published` (compare-and-set) and the new split `staged`.
    SwapSplits { old_split_ids: Vec<String>, new_split_id: String },
    MarkTombstonesApplied { split_id: String, through_seq: i64 },

    // ---- tombstones ----
    UpsertTombstones { items: Vec<TombstoneEntry> },
    PurgeTombstones { grace_ms: i64, limit: u64 },

    // ---- nodes ----
    /// Durable registry upsert (roles/address). Replies the draining flag.
    RegisterNode { id: String, roles: Vec<String>, address: Option<String> },
    /// Refresh the coarse durable `last_seen` of the given nodes.
    TouchNodes { ids: Vec<String> },
    SetNodeDraining { id: String, draining: bool },
    /// Remove the given (leader-judged dead) nodes and their placement rows,
    /// except rows that are a key's last copies.
    ExpireNodes { ids: Vec<String> },

    // ---- placement ----
    /// `only_if_known`: insert only for keys that already have a placement
    /// row. Replies `Inserted` (None = unknown key, Some(true) = new row,
    /// Some(false) = refreshed).
    RecordLocations { entries: Vec<LocationEntry>, only_if_known: bool },
    /// `node_id: None` removes every holder of the key.
    RemoveLocations { entries: Vec<(String, Option<String>)> },

    // ---- auth ----
    /// Create or update a user. With `admin_if_first`, the role becomes
    /// `admin` when no user exists yet (decided here, not by a racy read).
    UpsertUser {
        username: String,
        password_hash: String,
        role: String,
        streams: Vec<String>,
        admin_if_first: bool,
    },
    DeleteUser { username: String },
    CreateSession { token_hash: String, user_id: i64, expires_ms: i64 },
    CreateApiKey { name: String, key_hash: String, actions: Vec<String>, streams: Vec<String> },
    DeleteApiKey { name: String },

    // ---- alerts ----
    UpsertAlert {
        name: String,
        stream: String,
        query: serde_json::Value,
        condition_op: String,
        threshold: i64,
        window_secs: i64,
        interval_secs: i64,
        webhook_url: String,
        enabled: bool,
    },
    DeleteAlert { name: String },
    RecordAlertRun { name: String, status: String, count: Option<i64> },

    // ---- routing ----
    CreateRoutingRule {
        name: String,
        field: String,
        op: String,
        value: String,
        target_stream: String,
        copy: bool,
    },
    DeleteRoutingRule { name: String },

    /// Create a stream with everything `PUT /{index}` resolved (templates
    /// already composed in): replies `StreamCreated(row, false)` for an
    /// existing stream, unchanged.
    CreateIndex {
        name: String,
        mode: StreamMode,
        mapping: Option<serde_json::Value>,
        aliases: std::collections::BTreeMap<String, AliasProps>,
        /// Flat `index.*` settings to store with the stream.
        #[serde(default)]
        settings: std::collections::BTreeMap<String, serde_json::Value>,
    },
    /// `POST /{alias}/_rollover`: create `new_index` (as `CreateIndex`)
    /// and move the alias's write role from `old_index` to it, only if
    /// `old_index` is still the alias's write index.
    RolloverAlias {
        alias: String,
        old_index: String,
        new_index: String,
        mode: StreamMode,
        mapping: Option<serde_json::Value>,
        aliases: std::collections::BTreeMap<String, AliasProps>,
        settings: std::collections::BTreeMap<String, serde_json::Value>,
    },

    // ---- templates ----
    PutIndexTemplate { name: String, template: IndexTemplate, create: bool },
    PutComponentTemplate { name: String, template: ComponentTemplate, create: bool },
    PutLegacyTemplate { name: String, template: LegacyTemplate, create: bool },
    /// Delete every template of `kind` matching `pattern`; replies the names.
    DeleteTemplates { kind: TemplateKind, pattern: String },

    // ---- aliases ----
    /// One `POST /_aliases` request: every action applies, or none.
    /// Replies the names of indices a `remove_index` deleted.
    AliasActions { actions: Vec<AliasAction> },

    // ---- scrolls ----
    CreateScroll {
        id: String,
        stream: String,
        request: serde_json::Value,
        cursor: Option<serde_json::Value>,
        total: serde_json::Value,
        expires_ms: i64,
    },
    /// `cursor: None` keeps the cursor; `expires_ms: None` keeps the expiry.
    AdvanceScroll { id: String, cursor: Option<serde_json::Value>, expires_ms: Option<i64> },
    /// `ids: None` frees every scroll.
    DeleteScrolls { ids: Option<Vec<String>> },

    // ---- housekeeping ----
    /// Drop expired sessions and scroll contexts (bounded).
    PurgeExpired { limit: u64 },
    /// Enter/leave restore safe mode (destructive control jobs paused).
    SetSafeMode { on: bool },
}

impl Command {
    /// Short name for logs and metrics.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Command::EnsureStream { .. } => "ensure_stream",
            Command::UpdateStreamMapping { .. } => "update_stream_mapping",
            Command::SetStreamMode { .. } => "set_stream_mode",
            Command::PromoteStreamToDocument { .. } => "promote_stream_to_document",
            Command::UpdateStreamSettings { .. } => "update_stream_settings",
            Command::SetStreamsClosed { .. } => "set_streams_closed",
            Command::RolloverAlias { .. } => "rollover_alias",
            Command::SetStreamRetention { .. } => "set_stream_retention",
            Command::RetireStream { .. } => "retire_stream",
            Command::PurgeDeletedStreams { .. } => "purge_deleted_streams",
            Command::StageSplit { .. } => "stage_split",
            Command::PublishSplit { .. } => "publish_split",
            Command::SetSplitDynamicFields { .. } => "set_split_dynamic_fields",
            Command::MarkSplitsForDelete { .. } => "mark_splits_for_delete",
            Command::DeleteSplits { .. } => "delete_splits",
            Command::SwapSplits { .. } => "swap_splits",
            Command::MarkTombstonesApplied { .. } => "mark_tombstones_applied",
            Command::UpsertTombstones { .. } => "upsert_tombstones",
            Command::PurgeTombstones { .. } => "purge_tombstones",
            Command::RegisterNode { .. } => "register_node",
            Command::TouchNodes { .. } => "touch_nodes",
            Command::SetNodeDraining { .. } => "set_node_draining",
            Command::ExpireNodes { .. } => "expire_nodes",
            Command::RecordLocations { .. } => "record_locations",
            Command::RemoveLocations { .. } => "remove_locations",
            Command::UpsertUser { .. } => "upsert_user",
            Command::DeleteUser { .. } => "delete_user",
            Command::CreateSession { .. } => "create_session",
            Command::CreateApiKey { .. } => "create_api_key",
            Command::DeleteApiKey { .. } => "delete_api_key",
            Command::UpsertAlert { .. } => "upsert_alert",
            Command::DeleteAlert { .. } => "delete_alert",
            Command::RecordAlertRun { .. } => "record_alert_run",
            Command::CreateRoutingRule { .. } => "create_routing_rule",
            Command::DeleteRoutingRule { .. } => "delete_routing_rule",
            Command::AliasActions { .. } => "alias_actions",
            Command::CreateIndex { .. } => "create_index",
            Command::PutIndexTemplate { .. } => "put_index_template",
            Command::PutComponentTemplate { .. } => "put_component_template",
            Command::PutLegacyTemplate { .. } => "put_legacy_template",
            Command::DeleteTemplates { .. } => "delete_templates",
            Command::CreateScroll { .. } => "create_scroll",
            Command::AdvanceScroll { .. } => "advance_scroll",
            Command::DeleteScrolls { .. } => "delete_scrolls",
            Command::PurgeExpired { .. } => "purge_expired",
            Command::SetSafeMode { .. } => "set_safe_mode",
        }
    }
}

/// A logical failure of one command. The command made no changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub(crate) enum ApplyError {
    /// No live stream with that name (or id).
    #[error("stream not found: {0}")]
    StreamNotFound(String),
    /// The stream already holds data.
    #[error("stream '{0}' already holds data; its mode cannot be changed")]
    StreamModeFixed(String),
    /// Split missing or in the wrong state.
    #[error("split not found or not in expected state: {0}")]
    SplitStateConflict(String),
    /// A unique constraint would be violated.
    #[error("conflict: {0}")]
    Conflict(String),
    /// Invalid input.
    #[error("invalid: {0}")]
    Invalid(String),
    /// A named index (or an index glob) matched nothing.
    #[error("no such index [{0}]")]
    IndexNotFound(String),
    /// An alias to remove does not exist.
    #[error("aliases [{0}] missing")]
    AliasesMissing(String),
    /// An alias name OpenSearch rejects; the payload is the full reason.
    #[error("{0}")]
    InvalidAliasName(String),
    /// An index cannot take a name an alias already has.
    #[error("Invalid index name [{0}], already exists as alias")]
    IndexNameIsAlias(String),
    /// An alias would have more than one write index.
    #[error("alias [{alias}] has more than one write index [{}]", indices.join(","))]
    MultipleWriteIndices {
        /// The alias.
        alias: String,
        /// Its would-be write indices.
        indices: Vec<String>,
    },
    /// A request OpenSearch rejects, with its status and error type.
    #[error("{reason}")]
    Rejected {
        /// HTTP status.
        status: u16,
        /// OpenSearch error type.
        error_type: String,
        /// Reason text.
        reason: String,
    },
    /// Proposed under a leadership term that is no longer current.
    #[error("fenced: proposed in term {proposed}, appended in term {appended}")]
    Fenced {
        /// Term the proposer acted under.
        proposed: u64,
        /// Term the entry was appended in.
        appended: u64,
    },
}

/// The state machine's answer to one command.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(missing_docs)]
pub(crate) enum Reply {
    Unit,
    Bool(bool),
    Count(u64),
    Id(i64),
    Stream(StreamRow),
    /// The user, and whether it was the first user (bootstrap admin).
    User(UserRow, bool),
    ApiKey(ApiKeyRow),
    Alert(AlertRow),
    Rule(RoutingRuleRow),
    Inserted(Vec<Option<bool>>),
    Names(Vec<String>),
    /// A stream, and whether this command created it.
    StreamCreated(StreamRow, bool),
    Err(ApplyError),
}

impl Reply {
    /// Raft membership-change and blank entries reply `Unit`.
    pub(crate) fn into_result(self) -> Result<Reply, ApplyError> {
        match self {
            Reply::Err(e) => Err(e),
            other => Ok(other),
        }
    }
}
