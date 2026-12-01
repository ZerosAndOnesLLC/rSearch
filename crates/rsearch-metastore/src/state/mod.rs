//! The replicated state machine: redb tables, the command log, apply, and
//! the query layer. Raft-agnostic; `crate::raft` drives it.

pub(crate) mod apply;
pub(crate) mod apply_alias;
pub(crate) mod apply_cluster;
pub(crate) mod apply_data;
pub(crate) mod apply_template;
pub(crate) mod command;
pub(crate) mod index;
pub(crate) mod keys;
pub(crate) mod read;
pub(crate) mod rows;
pub(crate) mod store;
pub(crate) mod tables;
pub(crate) mod txn;

#[cfg(test)]
mod tests;
