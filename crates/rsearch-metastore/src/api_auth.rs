//! Users, sessions and API keys.

use crate::error::MetastoreResult;
use crate::metastore::{Metastore, unexpected};
use crate::state::command::{Command, Reply};
use crate::state::read;
use crate::types::{ApiKeyRecord, UserRecord};

impl Metastore {
    /// Total number of users. Linearizable: auth enforcement and the
    /// first-admin bootstrap hinge on "zero users", which a lagging
    /// replica must never report wrongly.
    pub async fn count_users(&self) -> MetastoreResult<i64> {
        Ok(self.read_linear(|t| read::count_users(t)).await? as i64)
    }

    /// Create or update (by username) a user.
    pub async fn upsert_user(
        &self,
        username: &str,
        password_hash: &str,
        role: &str,
        streams: &[String],
    ) -> MetastoreResult<UserRecord> {
        Ok(self
            .upsert_user_inner(username, password_hash, role, streams, false)
            .await?
            .0)
    }

    /// Create or update a user; if no user exists yet, this one becomes
    /// the bootstrap admin regardless of `role` (decided atomically by the
    /// state machine). Returns the user and whether it was the first.
    pub async fn upsert_user_bootstrapping(
        &self,
        username: &str,
        password_hash: &str,
        role: &str,
        streams: &[String],
    ) -> MetastoreResult<(UserRecord, bool)> {
        self.upsert_user_inner(username, password_hash, role, streams, true)
            .await
    }

    async fn upsert_user_inner(
        &self,
        username: &str,
        password_hash: &str,
        role: &str,
        streams: &[String],
        admin_if_first: bool,
    ) -> MetastoreResult<(UserRecord, bool)> {
        match self
            .propose(Command::UpsertUser {
                username: username.to_string(),
                password_hash: password_hash.to_string(),
                role: role.to_string(),
                streams: streams.to_vec(),
                admin_if_first,
            })
            .await?
        {
            Reply::User(row, first) => Ok((row.into(), first)),
            other => Err(unexpected(other)),
        }
    }

    /// Look up a user by username.
    pub async fn get_user(&self, username: &str) -> MetastoreResult<Option<UserRecord>> {
        let u = username.to_string();
        Ok(self
            .read_or_linear(move |t| read::get_user(t, &u))
            .await?
            .map(Into::into))
    }

    /// All users, ordered by username.
    pub async fn list_users(&self) -> MetastoreResult<Vec<UserRecord>> {
        Ok(self
            .read(|t| read::list_users(t))
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Delete a user (and its sessions); false if no such user existed.
    pub async fn delete_user(&self, username: &str) -> MetastoreResult<bool> {
        match self
            .propose(Command::DeleteUser {
                username: username.to_string(),
            })
            .await?
        {
            Reply::Bool(b) => Ok(b),
            other => Err(unexpected(other)),
        }
    }

    /// Store a login session keyed by token hash, expiring after
    /// `ttl_secs`. Also sweeps expired sessions.
    pub async fn create_session(&self, token_hash: &str, user_id: i64, ttl_secs: f64) -> MetastoreResult<()> {
        self.propose(Command::CreateSession {
            token_hash: token_hash.to_string(),
            user_id,
            expires_ms: Self::now_ms() + (ttl_secs * 1000.0) as i64,
        })
        .await?;
        Ok(())
    }

    /// Resolve a session token hash to its user; None when unknown or
    /// expired. A local miss is re-checked linearizably (login on one node,
    /// next request on another).
    pub async fn session_user(&self, token_hash: &str) -> MetastoreResult<Option<UserRecord>> {
        let tok = token_hash.to_string();
        let now = Self::now_ms();
        Ok(self
            .read_or_linear(move |t| read::session_user(t, &tok, now))
            .await?
            .map(Into::into))
    }

    /// Create or update (by name) an API key, storing only the hash.
    pub async fn create_api_key(
        &self,
        name: &str,
        key_hash: &str,
        actions: &[String],
        streams: &[String],
    ) -> MetastoreResult<ApiKeyRecord> {
        match self
            .propose(Command::CreateApiKey {
                name: name.to_string(),
                key_hash: key_hash.to_string(),
                actions: actions.to_vec(),
                streams: streams.to_vec(),
            })
            .await?
        {
            Reply::ApiKey(row) => Ok(row.into()),
            other => Err(unexpected(other)),
        }
    }

    /// Resolve an API key by its hash (read-only; a local miss is
    /// re-checked linearizably).
    pub async fn api_key_by_hash(&self, key_hash: &str) -> MetastoreResult<Option<ApiKeyRecord>> {
        let h = key_hash.to_string();
        Ok(self
            .read_or_linear(move |t| read::api_key_by_hash(t, &h))
            .await?
            .map(Into::into))
    }

    /// All API keys, ordered by name.
    pub async fn list_api_keys(&self) -> MetastoreResult<Vec<ApiKeyRecord>> {
        Ok(self
            .read(|t| read::list_api_keys(t))
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Delete an API key by name; false if no such key existed.
    pub async fn delete_api_key(&self, name: &str) -> MetastoreResult<bool> {
        match self
            .propose(Command::DeleteApiKey {
                name: name.to_string(),
            })
            .await?
        {
            Reply::Bool(b) => Ok(b),
            other => Err(unexpected(other)),
        }
    }
}
