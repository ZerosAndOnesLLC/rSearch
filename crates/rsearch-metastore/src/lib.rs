#![warn(missing_docs)]
//! Embedded, Raft-replicated metastore: the cluster's coordination layer.
//! Tracks streams, split lifecycle (staged → published →
//! marked_for_delete), node registry and liveness, object placement,
//! auth, routing rules, alerts and scroll contexts. State is replicated
//! with openraft across the control-role nodes and stored locally in redb
//! on every node; no external database. See `docs/raft-metastore.md`.

mod api_aliases;
mod api_auth;
mod api_cluster;
mod api_misc;
mod api_nodes;
mod api_splits;
mod api_streams;
mod api_templates;
mod api_tombstones;
mod error;
mod liveness;
mod metastore;
pub mod offline;
mod raft;
mod state;
mod templates;
mod types;

pub use api_cluster::{ClusterStatus, MetastoreMetrics};
pub use error::{MetastoreError, MetastoreResult};
pub use metastore::{LeadershipGuard, Metastore, MetastoreOptions};
pub use raft::network::{PeerTransport, TransportError};
pub use raft::node::RpcFailure;
pub use state::apply_alias::validate_alias_name;
pub use templates::{
    ComponentTemplate, Composed, IndexTemplate, LegacyTemplate, TemplateBody, TemplateSet, globs_intersect,
    flat_settings, merge_mappings, merge_settings, nest_settings, normalize_settings, patterns_overlap,
    STORED_SETTINGS, stored_settings,
};
pub use types::{
    AliasAction, AliasProps, AliasRecord, glob_matches,
    AlertRecord, ApiKeyRecord, NewSplit, NewTombstone, NodeRecord, ObjectLocation,
    RoutingRuleRecord, ScrollRecord, SplitRecord, SplitState, StreamMode, StreamRecord,
    StreamStats, StreamTombstoneStats, TombstoneRecord, UnderReplicatedKey, UserRecord,
};
