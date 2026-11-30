//! openraft type configuration for the metastore.

use serde::{Deserialize, Serialize};

use crate::state::command::{Reply, Request};

/// A cluster member as Raft membership records it: the node's advertised
/// internal address (`node.advertise_addr`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub(crate) struct MetaNode {
    pub(crate) addr: String,
}

impl std::fmt::Display for MetaNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.addr)
    }
}

openraft::declare_raft_types!(
    /// Raft types: node ids are the rSearch node id strings.
    pub(crate) TypeConfig:
        D = Request,
        R = Reply,
        NodeId = String,
        Node = MetaNode,
);

pub(crate) type LogId = openraft::alias::LogIdOf<TypeConfig>;
pub(crate) type Vote = openraft::alias::VoteOf<TypeConfig>;
pub(crate) type Entry = openraft::alias::EntryOf<TypeConfig>;
pub(crate) type StoredMembership = openraft::alias::StoredMembershipOf<TypeConfig>;
pub(crate) type SnapshotMeta = openraft::alias::SnapshotMetaOf<TypeConfig>;
pub(crate) type Raft = openraft::Raft<TypeConfig, super::state_machine::StateMachine>;
