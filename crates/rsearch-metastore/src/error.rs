use thiserror::Error;

/// Errors returned by metastore operations.
#[derive(Debug, Error)]
pub enum MetastoreError {
    /// No stream with the given name (or id).
    #[error("stream not found: {0}")]
    StreamNotFound(String),

    /// The stream already holds data, so its mode can no longer change.
    #[error("stream '{0}' already holds data; its mode cannot be changed")]
    StreamModeFixed(String),

    /// Split missing, or not in the state a transition requires.
    #[error("split not found or not in expected state: {0}")]
    SplitStateConflict(String),

    /// A unique constraint (name, key hash, ...) would be violated.
    #[error("conflict: {0}")]
    Conflict(String),

    /// Invalid input rejected by the metastore.
    #[error("invalid: {0}")]
    Invalid(String),

    /// A control-plane command proposed under a leadership term that is
    /// no longer current; the work must not be committed.
    #[error("fenced: leadership changed (proposed in term {proposed}, appended in {appended})")]
    Fenced {
        /// Term the proposer acted under.
        proposed: u64,
        /// Term the entry landed in.
        appended: u64,
    },

    /// This node is not the metastore leader (for leader-only operations).
    #[error("not the metastore leader")]
    NotLeader,

    /// No quorum / leader reachable, or this node is still catching up.
    #[error("metastore unavailable: {0}")]
    Unavailable(String),

    /// Invalid metastore/cluster configuration or identity.
    #[error("metastore configuration: {0}")]
    Config(String),

    /// Local storage failure.
    #[error("metastore storage: {0}")]
    Storage(String),
}

impl From<std::io::Error> for MetastoreError {
    fn from(e: std::io::Error) -> Self {
        MetastoreError::Storage(e.to_string())
    }
}

impl From<crate::state::txn::StoreError> for MetastoreError {
    fn from(e: crate::state::txn::StoreError) -> Self {
        MetastoreError::Storage(e.to_string())
    }
}

impl From<crate::state::command::ApplyError> for MetastoreError {
    fn from(e: crate::state::command::ApplyError) -> Self {
        use crate::state::command::ApplyError as A;
        match e {
            A::StreamNotFound(s) => MetastoreError::StreamNotFound(s),
            A::StreamModeFixed(s) => MetastoreError::StreamModeFixed(s),
            A::SplitStateConflict(s) => MetastoreError::SplitStateConflict(s),
            A::Conflict(s) => MetastoreError::Conflict(s),
            A::Invalid(s) => MetastoreError::Invalid(s),
            A::Fenced { proposed, appended } => MetastoreError::Fenced { proposed, appended },
        }
    }
}

/// Convenience alias for fallible metastore operations.
pub type MetastoreResult<T> = Result<T, MetastoreError>;
