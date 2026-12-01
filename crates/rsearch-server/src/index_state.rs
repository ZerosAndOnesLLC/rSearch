//! Index state OpenSearch enforces on every request (16.4): `_close`d
//! indices and `index.blocks.*`. The handling node reads both from
//! [`StreamCatalog`], a short-TTL snapshot of every stream; a node that
//! changed one drops its snapshot at once, peers within the TTL.

use std::collections::HashMap;
use std::sync::Arc;

use axum::http::StatusCode;
use axum::response::Response;
use serde_json::{Value, json};

use rsearch_metastore::StreamRecord;

use crate::search_api::es_error_with;

/// The blocks OpenSearch's `index.blocks.*` settings (and `_block`) set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Block {
    Read,
    Write,
    ReadOnly,
    ReadOnlyAllowDelete,
    Metadata,
}

impl Block {
    /// Every block, in the order a violation is reported.
    pub const ALL: [Block; 5] = [
        Block::ReadOnly,
        Block::Read,
        Block::Write,
        Block::Metadata,
        Block::ReadOnlyAllowDelete,
    ];

    /// The `index.blocks.{name}` / `_block/{name}` name.
    pub fn name(self) -> &'static str {
        match self {
            Block::Read => "read",
            Block::Write => "write",
            Block::ReadOnly => "read_only",
            Block::ReadOnlyAllowDelete => "read_only_allow_delete",
            Block::Metadata => "metadata",
        }
    }

    /// Parse a `_block/{name}` path segment.
    pub fn parse(name: &str) -> Option<Block> {
        Block::ALL.into_iter().find(|b| b.name() == name)
    }

    /// OpenSearch's status and block description.
    fn describe(self) -> (StatusCode, &'static str) {
        match self {
            Block::Read => (StatusCode::FORBIDDEN, "FORBIDDEN/7/index read (api)"),
            Block::Write => (StatusCode::FORBIDDEN, "FORBIDDEN/8/index write (api)"),
            Block::ReadOnly => (StatusCode::FORBIDDEN, "FORBIDDEN/5/index read-only (api)"),
            Block::ReadOnlyAllowDelete => (
                StatusCode::TOO_MANY_REQUESTS,
                "TOO_MANY_REQUESTS/12/disk usage exceeded flood-stage watermark, \
                 index has read-only-allow-delete block",
            ),
            Block::Metadata => (StatusCode::FORBIDDEN, "FORBIDDEN/9/index metadata (api)"),
        }
    }

    /// Whether this block stops `op`.
    fn stops(self, op: Op) -> bool {
        use Block as B;
        use Op as O;
        matches!(
            (self, op),
            (B::Read, O::Read)
                | (B::Write | B::ReadOnly | B::ReadOnlyAllowDelete, O::Write)
                | (B::Write | B::ReadOnly | B::ReadOnlyAllowDelete, O::DeleteDoc)
                | (B::Metadata, O::MetadataRead | O::MetadataWrite | O::DeleteIndex)
                | (B::ReadOnly | B::ReadOnlyAllowDelete, O::MetadataWrite)
                | (B::ReadOnly, O::DeleteIndex)
        )
    }
}

/// What a request does to an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// Search, count, document reads.
    Read,
    /// Index / create / update a document.
    Write,
    /// Delete a document.
    DeleteDoc,
    /// GET settings, mapping, index.
    MetadataRead,
    /// PUT settings (other than blocks), mapping.
    MetadataWrite,
    /// DELETE /{index}.
    DeleteIndex,
}

/// One index's closed flag and blocks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexState {
    pub closed: bool,
    pub blocks: Vec<Block>,
}

impl IndexState {
    pub fn of(record: &StreamRecord) -> Self {
        Self {
            closed: record.closed,
            blocks: Block::ALL
                .into_iter()
                .filter(|b| record.blocked(b.name()))
                .collect(),
        }
    }

    /// Why `op` on `index` is refused, if it is. A closed index refuses
    /// reads and writes; its metadata stays reachable.
    pub fn check(&self, index: &str, op: Op) -> Option<Violation> {
        if self.closed && matches!(op, Op::Read | Op::Write | Op::DeleteDoc) {
            return Some(Violation::Closed(index.to_string()));
        }
        self.blocks
            .iter()
            .find(|b| b.stops(op))
            .map(|b| Violation::Blocked(index.to_string(), *b))
    }
}

/// A refused operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Violation {
    Closed(String),
    Blocked(String, Block),
}

impl Violation {
    /// (status, error type, reason, extra fields) as OpenSearch reports it.
    pub fn parts(&self) -> (StatusCode, &'static str, String, Value) {
        match self {
            Violation::Closed(index) => (
                StatusCode::BAD_REQUEST,
                "index_closed_exception",
                "closed".to_string(),
                json!({"index": index}),
            ),
            Violation::Blocked(index, block) => {
                let (status, what) = block.describe();
                (
                    status,
                    "cluster_block_exception",
                    format!("index [{index}] blocked by: [{what}];"),
                    json!({}),
                )
            }
        }
    }

    /// The whole-request error response.
    pub fn response(&self) -> Response {
        let (status, error_type, reason, extra) = self.parts();
        es_error_with(status, error_type, &reason, extra)
    }

    /// The `error` object of a `_bulk` item (or an `_msearch` response).
    pub fn error_body(&self) -> Value {
        let (_, error_type, reason, extra) = self.parts();
        let mut error = json!({"type": error_type, "reason": reason});
        if let (Some(e), Some(x)) = (error.as_object_mut(), extra.as_object()) {
            e.extend(x.clone());
        }
        error
    }

    /// The HTTP status.
    pub fn status(&self) -> StatusCode {
        self.parts().0
    }
}

/// Every live stream's name and state, for wildcard expansion and
/// enforcement. Cached for a few seconds in [`crate::state::AppState`].
#[derive(Debug, Default)]
pub struct StreamCatalog {
    /// Every stream name, sorted.
    pub names: Arc<Vec<String>>,
    /// The open ones (what a wildcard expands to by default).
    pub open: Arc<Vec<String>>,
    states: HashMap<String, IndexState>,
}

impl StreamCatalog {
    pub fn from_records(records: &[StreamRecord]) -> Self {
        let mut names: Vec<String> = records.iter().map(|r| r.name.clone()).collect();
        names.sort();
        let open = names
            .iter()
            .filter(|n| records.iter().any(|r| &r.name == *n && !r.closed))
            .cloned()
            .collect();
        let states = records
            .iter()
            .map(|r| (r.name.clone(), IndexState::of(r)))
            .filter(|(_, s)| *s != IndexState::default())
            .collect();
        Self {
            names: Arc::new(names),
            open: Arc::new(open),
            states,
        }
    }

    /// The state of `index` (an unknown name has none).
    pub fn state(&self, index: &str) -> IndexState {
        self.states.get(index).cloned().unwrap_or_default()
    }

    /// Whether `index` is closed.
    pub fn is_closed(&self, index: &str) -> bool {
        self.states.get(index).is_some_and(|s| s.closed)
    }

    /// The first refused index among `indices` for `op`.
    pub fn check<'a>(&self, indices: impl IntoIterator<Item = &'a String>, op: Op) -> Option<Violation> {
        indices
            .into_iter()
            .find_map(|index| self.states.get(index).and_then(|s| s.check(index, op)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(name: &str, closed: bool, blocks: &[&str]) -> StreamRecord {
        StreamRecord {
            id: 1,
            name: name.into(),
            mapping: json!({}),
            retention_hours: None,
            mode: "log".into(),
            settings: blocks
                .iter()
                .map(|b| (format!("index.blocks.{b}"), json!("true")))
                .collect(),
            closed,
            created_ms: 0,
        }
    }

    #[test]
    fn blocks_stop_what_opensearch_stops() {
        let s = IndexState::of(&record("i", false, &["write"]));
        assert!(s.check("i", Op::Read).is_none());
        assert_eq!(s.check("i", Op::Write), Some(Violation::Blocked("i".into(), Block::Write)));
        assert!(s.check("i", Op::MetadataWrite).is_none(), "a write block leaves mappings alone");
        let s = IndexState::of(&record("i", false, &["read_only_allow_delete"]));
        assert_eq!(s.check("i", Op::Write).unwrap().status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(s.check("i", Op::DeleteDoc).is_some(), "only deleting the index is allowed");
        assert!(s.check("i", Op::DeleteIndex).is_none());
        let s = IndexState::of(&record("i", false, &["read_only"]));
        assert!(s.check("i", Op::DeleteIndex).is_some());
        assert!(s.check("i", Op::Read).is_none());
        let s = IndexState::of(&record("i", false, &["metadata"]));
        assert!(s.check("i", Op::MetadataRead).is_some());
        assert!(s.check("i", Op::Write).is_none());
        let s = IndexState::of(&record("i", true, &[]));
        assert_eq!(s.check("i", Op::Read), Some(Violation::Closed("i".into())));
        assert!(s.check("i", Op::MetadataRead).is_none());
        let (_, kind, reason, _) = Violation::Blocked("b1".into(), Block::Write).parts();
        assert_eq!(kind, "cluster_block_exception");
        assert_eq!(reason, "index [b1] blocked by: [FORBIDDEN/8/index write (api)];");
    }

    #[test]
    fn catalog_lists_open_indices_for_wildcards() {
        let catalog = StreamCatalog::from_records(&[record("b", true, &[]), record("a", false, &["read"])]);
        assert_eq!(*catalog.names, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(*catalog.open, vec!["a".to_string()]);
        assert!(catalog.is_closed("b"));
        let names = ["a".to_string()];
        assert_eq!(catalog.check(&names, Op::Read), Some(Violation::Blocked("a".into(), Block::Read)));
        assert_eq!(catalog.check(&names, Op::Write), None);
    }
}
