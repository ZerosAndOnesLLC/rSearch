use serde::{Deserialize, Serialize};

use crate::state::rows::{AlertRow, ApiKeyRow, RoutingRuleRow, ScrollRow, SplitRow, StreamRow, UserRow};

/// Lifecycle state of a split.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SplitState {
    /// Uploaded to storage but not yet visible to search.
    Staged,
    /// Live: visible to search queries.
    Published,
    /// Retired; the janitor deletes the object then the row.
    MarkedForDelete,
}

impl SplitState {
    /// The snake_case name.
    pub fn as_str(&self) -> &'static str {
        match self {
            SplitState::Staged => "staged",
            SplitState::Published => "published",
            SplitState::MarkedForDelete => "marked_for_delete",
        }
    }
}

impl std::str::FromStr for SplitState {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "staged" => Ok(SplitState::Staged),
            "published" => Ok(SplitState::Published),
            "marked_for_delete" => Ok(SplitState::MarkedForDelete),
            other => Err(format!("unknown split state '{other}'")),
        }
    }
}

/// How a stream treats writes to an existing `_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StreamMode {
    /// Append-only log store: every write is a new document; `delete` and
    /// `update` are rejected. The default.
    Log,
    /// Document index: `index` on an existing `_id` replaces it, `delete`
    /// and `update` work, reads filter tombstoned versions.
    Document,
}

impl StreamMode {
    /// The mode's wire/storage name.
    pub fn as_str(&self) -> &'static str {
        match self {
            StreamMode::Log => "log",
            StreamMode::Document => "document",
        }
    }

    /// Parse the wire/storage name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "log" => Some(StreamMode::Log),
            "document" => Some(StreamMode::Document),
            _ => None,
        }
    }
}

/// A stream (index).
#[derive(Debug, Clone)]
pub struct StreamRecord {
    /// Primary key; splits reference it via `stream_id`.
    pub id: i64,
    /// Unique stream (index) name.
    pub name: String,
    /// ES-style field mapping JSON the index schema is built from.
    pub mapping: serde_json::Value,
    /// Retention window in hours; None = keep forever.
    pub retention_hours: Option<i32>,
    /// Raw mode string; parse via [`StreamRecord::mode`].
    pub mode: String,
    /// User-set index settings, flat `index.`-prefixed keys with
    /// OpenSearch's string (or list) values.
    pub settings: std::collections::BTreeMap<String, serde_json::Value>,
    /// Closed by `POST /{index}/_close`.
    pub closed: bool,
    /// Creation time, epoch millis (`index.creation_date`).
    pub created_ms: i64,
}

impl StreamRecord {
    /// Parsed [`StreamMode`]; unknown strings fall back to `Log`.
    pub fn mode(&self) -> StreamMode {
        StreamMode::parse(&self.mode).unwrap_or(StreamMode::Log)
    }

    /// Whether this stream is a document-mode index.
    pub fn is_document_mode(&self) -> bool {
        self.mode() == StreamMode::Document
    }

    /// A user-set setting's value as a string (`index.blocks.write`).
    pub fn setting(&self, key: &str) -> Option<&str> {
        self.settings.get(key).and_then(serde_json::Value::as_str)
    }

    /// Whether `index.blocks.{block}` is set to true.
    pub fn blocked(&self, block: &str) -> bool {
        self.setting(&format!("index.blocks.{block}")) == Some("true")
    }
}

impl From<StreamRow> for StreamRecord {
    fn from(r: StreamRow) -> Self {
        Self {
            id: r.id as i64,
            name: r.name,
            mapping: r.mapping,
            retention_hours: r.retention_hours,
            mode: r.mode,
            settings: r.settings,
            closed: r.closed,
            created_ms: r.created_ms,
        }
    }
}

/// A split (immutable index file).
#[derive(Debug, Clone)]
pub struct SplitRecord {
    /// Primary key.
    pub id: i64,
    /// Globally unique split identifier.
    pub split_id: String,
    /// Owning stream's `StreamRecord::id`.
    pub stream_id: i64,
    /// Raw state string; parse via [`SplitRecord::state`].
    pub state: String,
    /// Object key of the split file in storage.
    pub storage_key: String,
    /// Number of documents in the split.
    pub doc_count: i64,
    /// Split file size in bytes.
    pub size_bytes: i64,
    /// Earliest document timestamp (epoch millis, inclusive).
    pub time_start_millis: i64,
    /// Latest document timestamp (epoch millis, inclusive).
    pub time_end_millis: i64,
    /// Byte length of the split file's footer metadata, so readers can
    /// open the split with ranged reads of just the tail.
    pub footer_len: i64,
    /// Id of the node that built the split, when known.
    pub created_by: Option<String>,
    /// Lowest `_seq` in the split; None for splits without ids.
    pub seq_min: Option<i64>,
    /// Highest `_seq` in the split; None for splits without ids.
    pub seq_max: Option<i64>,
    /// Highest tombstone `seq` applied when the split was built (0 for
    /// ingest-built splits: nothing applied yet).
    pub tombstone_seq_applied: i64,
    /// Split layout version it was built under (see
    /// `rsearch_index::CURRENT_SCHEMA_VERSION`).
    pub schema_version: i32,
}

impl SplitRecord {
    /// Parsed [`SplitState`]; unknown strings fall back to `Staged`.
    pub fn state(&self) -> SplitState {
        self.state.parse().unwrap_or(SplitState::Staged)
    }
}

impl From<SplitRow> for SplitRecord {
    fn from(r: SplitRow) -> Self {
        Self {
            id: r.id as i64,
            split_id: r.split_id,
            stream_id: r.stream_id as i64,
            state: r.state.as_str().to_string(),
            storage_key: r.storage_key,
            doc_count: r.doc_count,
            size_bytes: r.size_bytes,
            time_start_millis: r.time_start_millis,
            time_end_millis: r.time_end_millis,
            footer_len: r.footer_len,
            created_by: r.created_by,
            seq_min: r.seq_min,
            seq_max: r.seq_max,
            tombstone_seq_applied: r.tombstone_seq_applied,
            schema_version: r.schema_version,
        }
    }
}

/// A split to register (see `Metastore::stage_split`).
#[derive(Debug, Clone)]
pub struct NewSplit<'a> {
    /// Globally unique split identifier.
    pub split_id: &'a str,
    /// Owning stream id.
    pub stream_id: i64,
    /// Object key in storage.
    pub storage_key: &'a str,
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
    pub created_by: Option<&'a str>,
    /// Lowest `_seq` (None when the split has no ids).
    pub seq_min: Option<i64>,
    /// Highest `_seq` (None when the split has no ids).
    pub seq_max: Option<i64>,
    /// Highest tombstone seq applied while building.
    pub tombstone_seq_applied: i64,
    /// Split layout version it was built under.
    pub schema_version: i32,
    /// Unmapped field inventory as recorded in the split footer; None
    /// when the builder did not record one.
    pub dynamic_fields: Option<serde_json::Value>,
}

impl NewSplit<'_> {
    pub(crate) fn to_spec(&self) -> crate::state::command::SplitSpec {
        crate::state::command::SplitSpec {
            split_id: self.split_id.to_string(),
            stream_id: self.stream_id,
            storage_key: self.storage_key.to_string(),
            doc_count: self.doc_count,
            size_bytes: self.size_bytes,
            time_start_millis: self.time_start_millis,
            time_end_millis: self.time_end_millis,
            footer_len: self.footer_len,
            created_by: self.created_by.map(str::to_string),
            seq_min: self.seq_min,
            seq_max: self.seq_max,
            tombstone_seq_applied: self.tombstone_seq_applied,
            schema_version: self.schema_version,
            dynamic_fields: self.dynamic_fields.clone(),
        }
    }
}

/// Per-stream rollup over published splits (for `_cat/indices`).
#[derive(Debug, Clone, Serialize)]
pub struct StreamStats {
    /// Stream name.
    pub name: String,
    /// Retention window in hours; None = keep forever.
    pub retention_hours: Option<i32>,
    /// Stream mode (`log` | `document`).
    pub mode: String,
    /// Number of published splits.
    pub split_count: i64,
    /// Total documents across published splits.
    pub doc_count: i64,
    /// Total split bytes across published splits.
    pub size_bytes: i64,
}

/// A storage object with fewer live copies than the replication factor.
#[derive(Debug, Clone)]
pub struct UnderReplicatedKey {
    /// Object key that needs more copies.
    pub storage_key: String,
    /// Copies on nodes that are currently live.
    pub live_holders: i64,
}

/// A registered cluster node (for `_cat/nodes` and placement).
#[derive(Debug, Clone)]
pub struct NodeRecord {
    /// Unique node id.
    pub id: String,
    /// Roles the node serves (e.g. ingest, search, control).
    pub roles: Vec<String>,
    /// Advertised peer address; None if the node never announced one.
    pub address: Option<String>,
    /// Seconds since the node was last seen alive (see `liveness`).
    pub heartbeat_age_secs: f64,
    /// Draining nodes keep serving reads but receive no new object copies;
    /// the control leader copies their objects off (12.6).
    pub draining: bool,
    /// Seconds since the drain began; None when not draining. Surfaces
    /// long-lived (possibly forgotten) draining flags (#4).
    pub draining_since_secs: Option<f64>,
}

/// A console user.
#[derive(Debug, Clone)]
pub struct UserRecord {
    /// Primary key; sessions reference it via `user_id`.
    pub id: i64,
    /// Unique login name.
    pub username: String,
    /// Hashed password (never the plaintext).
    pub password_hash: String,
    /// admin | user
    pub role: String,
    /// Streams the user may access; `"*"` grants all streams.
    pub streams: Vec<String>,
}

impl From<UserRow> for UserRecord {
    fn from(r: UserRow) -> Self {
        Self {
            id: r.id as i64,
            username: r.username,
            password_hash: r.password_hash,
            role: r.role,
            streams: r.streams,
        }
    }
}

/// An API key. The key itself is never stored — only its hash — so this
/// record is safe to serialize in listings.
#[derive(Debug, Clone, Serialize)]
pub struct ApiKeyRecord {
    /// Primary key.
    pub id: i64,
    /// Unique key name (upsert key).
    pub name: String,
    /// Granted actions: subset of ingest, search, admin.
    pub actions: Vec<String>,
    /// Streams the key may access; `"*"` grants all streams.
    pub streams: Vec<String>,
}

impl From<ApiKeyRow> for ApiKeyRecord {
    fn from(r: ApiKeyRow) -> Self {
        Self {
            id: r.id as i64,
            name: r.name,
            actions: r.actions,
            streams: r.streams,
        }
    }
}

/// An alert definition: periodically run `query` over the trailing
/// window and fire a webhook when the hit count crosses `threshold`.
#[derive(Debug, Clone, Serialize)]
pub struct AlertRecord {
    /// Primary key.
    pub id: i64,
    /// Unique alert name (upsert key).
    pub name: String,
    /// Stream (index) the query runs against.
    pub stream: String,
    /// ES query DSL body executed for each run.
    pub query: serde_json::Value,
    /// gt | lt — how the hit count is compared to `threshold`.
    pub condition_op: String,
    /// Hit-count threshold the comparison uses.
    pub threshold: i64,
    /// Trailing time window each run queries, in seconds.
    pub window_secs: i64,
    /// Minimum seconds between runs.
    pub interval_secs: i64,
    /// URL POSTed to when the condition is met.
    pub webhook_url: String,
    /// Disabled alerts are never scheduled.
    pub enabled: bool,
    /// Status recorded by the most recent run; None before the first.
    pub last_status: Option<String>,
    /// Hit count from the most recent run; None before the first.
    pub last_count: Option<i64>,
}

impl From<AlertRow> for AlertRecord {
    fn from(r: AlertRow) -> Self {
        Self {
            id: r.id as i64,
            name: r.name,
            stream: r.stream,
            query: r.query,
            condition_op: r.condition_op,
            threshold: r.threshold,
            window_secs: r.window_secs,
            interval_secs: r.interval_secs,
            webhook_url: r.webhook_url,
            enabled: r.enabled,
            last_status: r.last_status,
            last_count: r.last_count,
        }
    }
}

/// A routing rule: if `field` matches per `op`/`value`, the document is
/// moved (or, with `copy`, also written) to `target_stream`.
#[derive(Debug, Clone, Serialize)]
pub struct RoutingRuleRecord {
    /// Primary key.
    pub id: i64,
    /// Unique rule name (upsert key).
    pub name: String,
    /// Top-level document field the condition inspects.
    pub field: String,
    /// eq | contains | exists
    pub op: String,
    /// Comparison value; unused for `exists`.
    pub value: String,
    /// Stream matching documents are routed to.
    pub target_stream: String,
    /// true = copy (also keep the original destination);
    /// false = move (replace it).
    pub copy: bool,
}

impl From<RoutingRuleRow> for RoutingRuleRecord {
    fn from(r: RoutingRuleRow) -> Self {
        Self {
            id: r.id as i64,
            name: r.name,
            field: r.field,
            op: r.op,
            value: r.value,
            target_stream: r.target_stream,
            copy: r.copy,
        }
    }
}

/// A stored scroll context.
#[derive(Debug, Clone)]
pub struct ScrollRecord {
    /// Opaque scroll id handed to the client.
    pub id: String,
    /// Stream the scroll runs against.
    pub stream: String,
    /// The `_search` body it was opened with (aggregations removed).
    pub request: serde_json::Value,
    /// `sort` values of the last hit served; None until a page had hits.
    pub cursor: Option<serde_json::Value>,
    /// `hits.total` of the first page.
    pub total: serde_json::Value,
}

impl ScrollRecord {
    pub(crate) fn from_row(id: &str, r: ScrollRow) -> Self {
        Self {
            id: id.to_string(),
            stream: r.stream,
            request: r.request,
            cursor: r.cursor,
            total: r.total,
        }
    }
}

/// One tombstone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TombstoneRecord {
    /// Monotonic tombstone ordinal (re-issued when a row is updated), the
    /// cursor incremental readers page by.
    pub seq: i64,
    /// The document id the tombstone hides versions of.
    pub doc_id: String,
    /// Versions with `_seq` strictly below this are hidden.
    pub before_seq: i64,
}

/// A tombstone to write: (stream id, document id, before_seq).
#[derive(Debug, Clone)]
pub struct NewTombstone {
    /// Owning stream id.
    pub stream_id: i64,
    /// Document id.
    pub doc_id: String,
    /// Hide versions with `_seq` below this.
    pub before_seq: i64,
}

/// Per-stream tombstone rollup for the compaction job.
#[derive(Debug, Clone)]
pub struct StreamTombstoneStats {
    /// Stream id.
    pub stream_id: i64,
    /// Tombstone rows for the stream.
    pub count: i64,
    /// Age of the oldest row, seconds.
    pub oldest_age_secs: f64,
    /// Highest tombstone seq issued for the stream.
    pub max_seq: i64,
}

/// One placement row to record (see `Metastore::record_object_locations`).
#[derive(Debug, Clone)]
pub struct ObjectLocation {
    /// Object key.
    pub storage_key: String,
    /// Holder node.
    pub node_id: String,
    /// Object size in bytes.
    pub size_bytes: i64,
}

/// An alias's per-index properties (OpenSearch alias metadata). Routing is
/// stored and reported but has no effect: rSearch has no shards to route.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AliasProps {
    /// Query DSL every search through the alias is filtered by.
    pub filter: Option<serde_json::Value>,
    /// Routing value for writes through the alias.
    pub index_routing: Option<String>,
    /// Routing values for searches through the alias.
    pub search_routing: Option<String>,
    /// `Some(true)`: writes through the alias land in this index.
    /// `Some(false)`: never the write index, even when it is the only one.
    pub is_write_index: Option<bool>,
    /// Hidden aliases are not matched by wildcard expressions.
    pub is_hidden: Option<bool>,
}

/// One alias on one index.
#[derive(Debug, Clone, PartialEq)]
pub struct AliasRecord {
    /// Alias name.
    pub alias: String,
    /// Index (stream) name the alias points at.
    pub index: String,
    /// Filter, routing and write-index flags.
    pub props: AliasProps,
}

/// One `POST /_aliases` action. `indices` entries may be globs (`*`),
/// as may `aliases` in a remove; every action of a request applies
/// atomically or not at all.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AliasAction {
    /// Point each alias at each index (replacing an existing definition).
    Add {
        /// Index names or globs.
        indices: Vec<String>,
        /// Alias names (no globs).
        aliases: Vec<String>,
        /// Properties every added (alias, index) pair gets.
        props: AliasProps,
    },
    /// Remove aliases from indices.
    Remove {
        /// Index names or globs.
        indices: Vec<String>,
        /// Alias names or globs.
        aliases: Vec<String>,
        /// `Some(false)`: a missing alias is not an error.
        must_exist: Option<bool>,
    },
    /// Delete the indices themselves (and so their aliases).
    RemoveIndex {
        /// Index names or globs.
        indices: Vec<String>,
    },
}

/// `*` glob match (any run of characters, including none); a pattern
/// without `*` is an exact name. Shared by index expressions, alias
/// patterns and identity stream scopes.
pub fn glob_matches(pattern: &str, name: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == name;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if !name.starts_with(first) {
        return false;
    }
    let mut rest = &name[first.len()..];
    // Middle pieces must appear in order; the final piece must end the
    // name (and not overlap what the earlier pieces consumed).
    for piece in &parts[1..parts.len() - 1] {
        match rest.find(piece) {
            Some(at) => rest = &rest[at + piece.len()..],
            None => return false,
        }
    }
    rest.ends_with(last) && rest.len() >= last.len()
}
