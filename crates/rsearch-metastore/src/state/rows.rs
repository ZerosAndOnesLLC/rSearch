//! Stored row types. Each value is `[FORMAT_VERSION] ++ serde_json`.
//! A format change bumps the version and adds an upgrade arm to `decode`
//! (this replaces SQL migrations).

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::types::SplitState;

/// Current value format version.
pub(crate) const FORMAT_VERSION: u8 = 1;

/// A value that could not be decoded: corruption, or a newer format than
/// this binary understands (a downgrade).
#[derive(Debug, thiserror::Error)]
pub(crate) enum CodecError {
    #[error("empty metastore value")]
    Empty,
    #[error("unsupported metastore value format {0}")]
    Version(u8),
    #[error("metastore value decode: {0}")]
    Json(#[from] serde_json::Error),
}

pub(crate) fn encode<T: Serialize>(v: &T) -> Vec<u8> {
    let mut out = vec![FORMAT_VERSION];
    // Serializing plain owned structs to a Vec cannot fail.
    serde_json::to_writer(&mut out, v).expect("metastore row serialization");
    out
}

pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, CodecError> {
    let (&version, body) = bytes.split_first().ok_or(CodecError::Empty)?;
    match version {
        FORMAT_VERSION => Ok(serde_json::from_slice(body)?),
        other => Err(CodecError::Version(other)),
    }
}

pub(crate) fn state_code(s: SplitState) -> u8 {
    match s {
        SplitState::Staged => 0,
        SplitState::Published => 1,
        SplitState::MarkedForDelete => 2,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct StreamRow {
    pub id: u64,
    pub name: String,
    pub mapping: serde_json::Value,
    pub retention_hours: Option<i32>,
    pub mode: String,
    pub created_ms: i64,
    pub updated_ms: i64,
    pub deleted_ms: Option<i64>,
    /// User-set index settings, flat `index.`-prefixed keys (16.4).
    #[serde(default)]
    pub settings: std::collections::BTreeMap<String, serde_json::Value>,
    /// Closed by `_close` (16.4): no reads or writes until `_open`.
    #[serde(default)]
    pub closed: bool,
}

/// Rollups kept current by apply, replacing whole-table aggregates.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct StreamStatsRow {
    /// Splits in any state (for "mode is fixed once the stream has data"
    /// and "a retired stream row is purged once no split references it").
    pub total_splits: u64,
    pub published_splits: u64,
    pub published_docs: i64,
    pub published_bytes: i64,
    /// High-water mark of `seq_max` over staged/published splits. It never
    /// decreases: callers use it as a lower bound for their sequence clock,
    /// for which any value >= the true max is safe.
    pub max_seq: Option<i64>,
    pub tombstones: u64,
    pub tombstone_max_seq: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SplitRow {
    pub id: u64,
    pub split_id: String,
    pub stream_id: u64,
    pub state: SplitState,
    pub storage_key: String,
    pub doc_count: i64,
    pub size_bytes: i64,
    pub time_start_millis: i64,
    pub time_end_millis: i64,
    pub footer_len: i64,
    pub created_by: Option<String>,
    pub seq_min: Option<i64>,
    pub seq_max: Option<i64>,
    pub tombstone_seq_applied: i64,
    pub schema_version: i32,
    pub dynamic_fields: Option<serde_json::Value>,
    pub created_ms: i64,
    pub updated_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct NodeRow {
    pub id: String,
    pub roles: Vec<String>,
    pub address: Option<String>,
    pub started_ms: i64,
    /// Coarse durable liveness (refreshed every few minutes by the leader);
    /// the fine-grained view lives in leader memory.
    pub last_seen_ms: i64,
    pub draining: bool,
    pub draining_since_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct LocationRow {
    pub size_bytes: i64,
    pub created_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct KeySummaryRow {
    pub holders: u64,
    /// Newest placement row's creation time for the key.
    pub newest_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TombstoneRow {
    pub seq: i64,
    pub before_seq: i64,
    pub created_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct UserRow {
    pub id: u64,
    pub username: String,
    pub password_hash: String,
    pub role: String,
    pub streams: Vec<String>,
    pub created_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SessionRow {
    pub user_id: u64,
    pub expires_ms: i64,
    pub created_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ApiKeyRow {
    pub id: u64,
    pub name: String,
    pub key_hash: String,
    pub actions: Vec<String>,
    pub streams: Vec<String>,
    pub created_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AlertRow {
    pub id: u64,
    pub name: String,
    pub stream: String,
    pub query: serde_json::Value,
    pub condition_op: String,
    pub threshold: i64,
    pub window_secs: i64,
    pub interval_secs: i64,
    pub webhook_url: String,
    pub enabled: bool,
    pub last_run_ms: Option<i64>,
    pub last_status: Option<String>,
    pub last_count: Option<i64>,
    pub created_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RoutingRuleRow {
    pub id: u64,
    pub name: String,
    pub field: String,
    pub op: String,
    pub value: String,
    pub target_stream: String,
    pub copy: bool,
    pub created_ms: i64,
}

/// An alias on one index; key (alias, index).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct AliasRow {
    pub filter: Option<serde_json::Value>,
    pub index_routing: Option<String>,
    pub search_routing: Option<String>,
    pub is_write_index: Option<bool>,
    pub is_hidden: Option<bool>,
}

impl From<crate::types::AliasProps> for AliasRow {
    fn from(p: crate::types::AliasProps) -> Self {
        Self {
            filter: p.filter,
            index_routing: p.index_routing,
            search_routing: p.search_routing,
            is_write_index: p.is_write_index,
            is_hidden: p.is_hidden,
        }
    }
}

impl From<AliasRow> for crate::types::AliasProps {
    fn from(r: AliasRow) -> Self {
        Self {
            filter: r.filter,
            index_routing: r.index_routing,
            search_routing: r.search_routing,
            is_write_index: r.is_write_index,
            is_hidden: r.is_hidden,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ScrollRow {
    pub stream: String,
    pub request: serde_json::Value,
    pub cursor: Option<serde_json::Value>,
    pub total: serde_json::Value,
    pub created_ms: i64,
    pub expires_ms: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_version_check() {
        let row = KeySummaryRow {
            holders: 2,
            newest_ms: 7,
        };
        let bytes = encode(&row);
        assert_eq!(bytes[0], FORMAT_VERSION);
        let back: KeySummaryRow = decode(&bytes).unwrap();
        assert_eq!(back.holders, 2);
        let mut future = bytes.clone();
        future[0] = FORMAT_VERSION + 1;
        assert!(matches!(
            decode::<KeySummaryRow>(&future),
            Err(CodecError::Version(_))
        ));
    }
}
