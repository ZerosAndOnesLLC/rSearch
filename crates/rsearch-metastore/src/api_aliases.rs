//! Index aliases (OpenSearch `_alias`/`_aliases`).

use crate::error::MetastoreResult;
use crate::metastore::{Metastore, unexpected};
use crate::state::apply_alias::all_aliases;
use crate::state::command::{Command, Reply};
use crate::types::{AliasAction, AliasRecord};

impl Metastore {
    /// Every alias, ordered by (alias, index).
    pub async fn list_aliases(&self) -> MetastoreResult<Vec<AliasRecord>> {
        Ok(self
            .read(all_aliases)
            .await?
            .into_iter()
            .map(|((alias, index), row)| AliasRecord {
                alias,
                index,
                props: row.into(),
            })
            .collect())
    }

    /// A counter that moves whenever this node applies a change to the
    /// alias table. Cache [`Metastore::list_aliases`] keyed by it: read the
    /// generation first, then the aliases.
    pub fn alias_generation(&self) -> u64 {
        self.inner.node.store.alias_generation()
    }

    /// Apply one `POST /_aliases` request atomically. Returns the indices
    /// a `remove_index` action deleted.
    pub async fn alias_actions(&self, actions: Vec<AliasAction>) -> MetastoreResult<Vec<String>> {
        match self.propose(Command::AliasActions { actions }).await? {
            Reply::Names(retired) => Ok(retired),
            other => Err(unexpected(other)),
        }
    }
}
