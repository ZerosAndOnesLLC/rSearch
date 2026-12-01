//! redb table definitions for the state machine. Every table maps encoded
//! byte keys (see `keys.rs`) to versioned serde values (see `rows.rs`).
//! Index tables store an empty value; the key carries everything.

use redb::TableDefinition;

pub(crate) type Table = TableDefinition<'static, &'static [u8], &'static [u8]>;

/// Singleton values: applied log id, membership, id counters.
pub(crate) const META: Table = TableDefinition::new("meta");

/// streams: id(u64) -> StreamRow
pub(crate) const STREAMS: Table = TableDefinition::new("streams");
/// live stream name -> id(u64). Retired streams are renamed out of it.
pub(crate) const STREAMS_BY_NAME: Table = TableDefinition::new("streams_by_name");
/// stream_id(u64) -> StreamStatsRow
pub(crate) const STREAM_STATS: Table = TableDefinition::new("stream_stats");

/// splits: id(u64) -> SplitRow
pub(crate) const SPLITS: Table = TableDefinition::new("splits");
/// split_id(str) -> id(u64)
pub(crate) const SPLITS_BY_SPLIT_ID: Table = TableDefinition::new("splits_by_split_id");
/// (stream u64, state u8, time_start i64, id u64)
pub(crate) const SPLITS_BY_STREAM_STATE_START: Table =
    TableDefinition::new("splits_by_stream_state_start");
/// (state u8, created i64, id u64) — staged-orphan scan
pub(crate) const SPLITS_BY_STATE_CREATED: Table = TableDefinition::new("splits_by_state_created");
/// (state u8, updated i64, id u64) — GC scan
pub(crate) const SPLITS_BY_STATE_UPDATED: Table = TableDefinition::new("splits_by_state_updated");
/// (storage_key str, id u64)
pub(crate) const SPLITS_BY_STORAGE_KEY: Table = TableDefinition::new("splits_by_storage_key");
/// (stream u64, tombstone_seq_applied i64, time_start i64, id u64) for
/// staged/published splits that carry ids.
pub(crate) const SPLITS_BY_STREAM_APPLIED: Table =
    TableDefinition::new("splits_by_stream_applied");
/// (schema_version i64, time_end desc i64, id u64) for published splits.
pub(crate) const SPLITS_PUBLISHED_BY_SCHEMA: Table =
    TableDefinition::new("splits_published_by_schema");
/// (time_end desc i64, id u64) for published splits with no dynamic_fields.
pub(crate) const SPLITS_MISSING_DYN: Table = TableDefinition::new("splits_missing_dyn");

/// nodes: id(str) -> NodeRow (durable registry)
pub(crate) const NODES: Table = TableDefinition::new("nodes");

/// (storage_key str, node str) -> LocationRow
pub(crate) const LOCATIONS: Table = TableDefinition::new("locations");
/// (node str, storage_key str)
pub(crate) const LOCATIONS_BY_NODE: Table = TableDefinition::new("locations_by_node");
/// (node str, created i64, storage_key str) — oldest-first drain order
pub(crate) const LOCATIONS_BY_NODE_CREATED: Table =
    TableDefinition::new("locations_by_node_created");
/// storage_key(str) -> KeySummaryRow (holder count, newest row time)
pub(crate) const KEY_SUMMARY: Table = TableDefinition::new("key_summary");
/// (holders u64, storage_key str)
pub(crate) const KEYS_BY_HOLDERS: Table = TableDefinition::new("keys_by_holders");
/// node(str) -> held bytes (u64 big-endian)
pub(crate) const NODE_BYTES: Table = TableDefinition::new("node_bytes");

/// (stream u64, doc_id str) -> TombstoneRow
pub(crate) const TOMBSTONES: Table = TableDefinition::new("tombstones");
/// (stream u64, seq i64) -> doc_id
pub(crate) const TOMBSTONES_BY_SEQ: Table = TableDefinition::new("tombstones_by_seq");
/// (created i64, stream u64, seq i64) — purge order
pub(crate) const TOMBSTONES_BY_CREATED: Table = TableDefinition::new("tombstones_by_created");
/// (stream u64, created i64, seq i64) — per-stream oldest
pub(crate) const TOMBSTONES_BY_STREAM_CREATED: Table =
    TableDefinition::new("tombstones_by_stream_created");

/// users: id(u64) -> UserRow
pub(crate) const USERS: Table = TableDefinition::new("users");
/// username -> id
pub(crate) const USERS_BY_NAME: Table = TableDefinition::new("users_by_name");
/// token_hash -> SessionRow
pub(crate) const SESSIONS: Table = TableDefinition::new("sessions");
/// (user u64, token_hash str) — cascade on user delete
pub(crate) const SESSIONS_BY_USER: Table = TableDefinition::new("sessions_by_user");
/// (expires i64, token_hash str)
pub(crate) const SESSIONS_BY_EXPIRY: Table = TableDefinition::new("sessions_by_expiry");
/// api key id(u64) -> ApiKeyRow
pub(crate) const API_KEYS: Table = TableDefinition::new("api_keys");
/// name -> id
pub(crate) const API_KEYS_BY_NAME: Table = TableDefinition::new("api_keys_by_name");
/// key_hash -> id
pub(crate) const API_KEYS_BY_HASH: Table = TableDefinition::new("api_keys_by_hash");

/// alert id(u64) -> AlertRow
pub(crate) const ALERTS: Table = TableDefinition::new("alerts");
/// name -> id
pub(crate) const ALERTS_BY_NAME: Table = TableDefinition::new("alerts_by_name");

/// rule id(u64) -> RoutingRuleRow
pub(crate) const RULES: Table = TableDefinition::new("routing_rules");
/// name -> id
pub(crate) const RULES_BY_NAME: Table = TableDefinition::new("routing_rules_by_name");

/// scroll id(str) -> ScrollRow
pub(crate) const SCROLLS: Table = TableDefinition::new("scrolls");
/// (expires i64, id str)
pub(crate) const SCROLLS_BY_EXPIRY: Table = TableDefinition::new("scrolls_by_expiry");

/// (alias str, index str) -> AliasRow
pub(crate) const ALIASES: Table = TableDefinition::new("aliases");
/// (index str, alias str) — cascade on index delete
pub(crate) const ALIASES_BY_INDEX: Table = TableDefinition::new("aliases_by_index");

/// template name -> IndexTemplate (composable `_index_template`)
pub(crate) const INDEX_TEMPLATES: Table = TableDefinition::new("index_templates");
/// template name -> ComponentTemplate
pub(crate) const COMPONENT_TEMPLATES: Table = TableDefinition::new("component_templates");
/// template name -> LegacyTemplate (`_template`)
pub(crate) const LEGACY_TEMPLATES: Table = TableDefinition::new("legacy_templates");

/// req_id -> stored reply of an applied request (retry dedup).
pub(crate) const REQUESTS: Table = TableDefinition::new("requests");
/// (created i64, req_id str) — expiry order.
pub(crate) const REQUESTS_BY_TIME: Table = TableDefinition::new("requests_by_time");

/// Every table, for snapshot export/import and dumps.
pub(crate) const ALL: &[Table] = &[
    META,
    STREAMS,
    STREAMS_BY_NAME,
    STREAM_STATS,
    SPLITS,
    SPLITS_BY_SPLIT_ID,
    SPLITS_BY_STREAM_STATE_START,
    SPLITS_BY_STATE_CREATED,
    SPLITS_BY_STATE_UPDATED,
    SPLITS_BY_STORAGE_KEY,
    SPLITS_BY_STREAM_APPLIED,
    SPLITS_PUBLISHED_BY_SCHEMA,
    SPLITS_MISSING_DYN,
    NODES,
    LOCATIONS,
    LOCATIONS_BY_NODE,
    LOCATIONS_BY_NODE_CREATED,
    KEY_SUMMARY,
    KEYS_BY_HOLDERS,
    NODE_BYTES,
    TOMBSTONES,
    TOMBSTONES_BY_SEQ,
    TOMBSTONES_BY_CREATED,
    TOMBSTONES_BY_STREAM_CREATED,
    USERS,
    USERS_BY_NAME,
    SESSIONS,
    SESSIONS_BY_USER,
    SESSIONS_BY_EXPIRY,
    API_KEYS,
    API_KEYS_BY_NAME,
    API_KEYS_BY_HASH,
    ALERTS,
    ALERTS_BY_NAME,
    RULES,
    RULES_BY_NAME,
    SCROLLS,
    SCROLLS_BY_EXPIRY,
    REQUESTS,
    REQUESTS_BY_TIME,
    // Appended: snapshot records carry the table's position in this list.
    ALIASES,
    ALIASES_BY_INDEX,
    INDEX_TEMPLATES,
    COMPONENT_TEMPLATES,
    LEGACY_TEMPLATES,
];
