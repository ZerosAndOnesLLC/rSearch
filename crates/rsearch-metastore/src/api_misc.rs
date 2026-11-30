//! Alerts, routing rules and scroll contexts.

use crate::error::MetastoreResult;
use crate::metastore::{Metastore, unexpected};
use crate::state::command::{Command, Reply};
use crate::state::read;
use crate::types::{AlertRecord, RoutingRuleRecord, ScrollRecord};

/// Most expired sessions/scrolls one sweep command removes.
const EXPIRE_BATCH: u64 = 10_000;

impl Metastore {
    // ---- alerts ----

    /// Create or update (by name) an alert definition. Rejects any
    /// `condition_op` other than gt or lt.
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_alert(
        &self,
        name: &str,
        stream: &str,
        query: &serde_json::Value,
        condition_op: &str,
        threshold: i64,
        window_secs: i64,
        interval_secs: i64,
        webhook_url: &str,
        enabled: bool,
    ) -> MetastoreResult<AlertRecord> {
        match self
            .propose(Command::UpsertAlert {
                name: name.to_string(),
                stream: stream.to_string(),
                query: query.clone(),
                condition_op: condition_op.to_string(),
                threshold,
                window_secs,
                interval_secs,
                webhook_url: webhook_url.to_string(),
                enabled,
            })
            .await?
        {
            Reply::Alert(row) => Ok(row.into()),
            other => Err(unexpected(other)),
        }
    }

    /// All alerts, ordered by name.
    pub async fn list_alerts(&self) -> MetastoreResult<Vec<AlertRecord>> {
        Ok(self
            .read(|t| read::list_alerts(t))
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Delete an alert by name; false if no such alert existed.
    pub async fn delete_alert(&self, name: &str) -> MetastoreResult<bool> {
        match self
            .propose(Command::DeleteAlert {
                name: name.to_string(),
            })
            .await?
        {
            Reply::Bool(b) => Ok(b),
            other => Err(unexpected(other)),
        }
    }

    /// Enabled alerts whose interval has elapsed since their last run.
    pub async fn due_alerts(&self) -> MetastoreResult<Vec<AlertRecord>> {
        let now = Self::now_ms();
        Ok(self
            .read(move |t| read::due_alerts(t, now))
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Stamp an alert's last run: time, status, and hit count.
    pub async fn record_alert_run(&self, name: &str, status: &str, count: Option<i64>) -> MetastoreResult<()> {
        self.propose(Command::RecordAlertRun {
            name: name.to_string(),
            status: status.to_string(),
            count,
        })
        .await?;
        Ok(())
    }

    // ---- routing rules ----

    /// All routing rules, ordered by id (creation order).
    pub async fn list_routing_rules(&self) -> MetastoreResult<Vec<RoutingRuleRecord>> {
        Ok(self
            .read(|t| read::list_routing_rules(t))
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Create or update (by name) a routing rule. Rejects any `op` other
    /// than eq, contains, or exists.
    pub async fn create_routing_rule(
        &self,
        name: &str,
        field: &str,
        op: &str,
        value: &str,
        target_stream: &str,
        copy: bool,
    ) -> MetastoreResult<RoutingRuleRecord> {
        match self
            .propose(Command::CreateRoutingRule {
                name: name.to_string(),
                field: field.to_string(),
                op: op.to_string(),
                value: value.to_string(),
                target_stream: target_stream.to_string(),
                copy,
            })
            .await?
        {
            Reply::Rule(row) => Ok(row.into()),
            other => Err(unexpected(other)),
        }
    }

    /// Delete a rule by name; false if no such rule existed.
    pub async fn delete_routing_rule(&self, name: &str) -> MetastoreResult<bool> {
        match self
            .propose(Command::DeleteRoutingRule {
                name: name.to_string(),
            })
            .await?
        {
            Reply::Bool(b) => Ok(b),
            other => Err(unexpected(other)),
        }
    }

    // ---- scrolls (issue #72) ----

    /// Register a scroll opened by the first page of a search.
    pub async fn create_scroll(
        &self,
        id: &str,
        stream: &str,
        request: &serde_json::Value,
        cursor: Option<&serde_json::Value>,
        total: &serde_json::Value,
        keep_alive_secs: f64,
    ) -> MetastoreResult<()> {
        self.propose(Command::CreateScroll {
            id: id.to_string(),
            stream: stream.to_string(),
            request: request.clone(),
            cursor: cursor.cloned(),
            total: total.clone(),
            expires_ms: Self::now_ms() + (keep_alive_secs * 1000.0) as i64,
        })
        .await?;
        Ok(())
    }

    /// A live scroll context by id. Linearizable, so the next page may hit
    /// any node and still see the cursor the previous page advanced.
    pub async fn get_scroll(&self, id: &str) -> MetastoreResult<Option<ScrollRecord>> {
        let owned = id.to_string();
        let now = Self::now_ms();
        Ok(self
            .read_linear(move |t| read::get_scroll(t, &owned, now))
            .await?
            .map(|row| ScrollRecord::from_row(id, row)))
    }

    /// Advance a scroll past the page just served and renew its expiry.
    /// A page without hits leaves the cursor where it was.
    pub async fn advance_scroll(
        &self,
        id: &str,
        cursor: Option<&serde_json::Value>,
        keep_alive_secs: f64,
    ) -> MetastoreResult<()> {
        self.propose(Command::AdvanceScroll {
            id: id.to_string(),
            cursor: cursor.cloned(),
            expires_ms: Some(Self::now_ms() + (keep_alive_secs * 1000.0) as i64),
        })
        .await?;
        Ok(())
    }

    /// Advance the cursor without touching the expiry.
    pub async fn advance_scroll_cursor(&self, id: &str, cursor: Option<&serde_json::Value>) -> MetastoreResult<()> {
        self.propose(Command::AdvanceScroll {
            id: id.to_string(),
            cursor: cursor.cloned(),
            expires_ms: None,
        })
        .await?;
        Ok(())
    }

    /// Every live context's (id, stream), for scope filtering.
    /// Linearizable (a just-opened scroll on another node is listed).
    pub async fn list_scrolls(&self) -> MetastoreResult<Vec<(String, String)>> {
        let now = Self::now_ms();
        self.read_linear(move |t| read::list_scrolls(t, now)).await
    }

    /// Free scroll contexts by id; returns how many existed.
    pub async fn delete_scrolls(&self, ids: &[String]) -> MetastoreResult<u64> {
        match self
            .propose(Command::DeleteScrolls {
                ids: Some(ids.to_vec()),
            })
            .await?
        {
            Reply::Count(n) => Ok(n),
            other => Err(unexpected(other)),
        }
    }

    /// Free every scroll context (`DELETE /_search/scroll/_all`).
    pub async fn delete_all_scrolls(&self) -> MetastoreResult<u64> {
        match self.propose(Command::DeleteScrolls { ids: None }).await? {
            Reply::Count(n) => Ok(n),
            other => Err(unexpected(other)),
        }
    }

    /// Drop expired scroll contexts and sessions (control job).
    pub async fn purge_expired_scrolls(&self) -> MetastoreResult<u64> {
        match self
            .propose(Command::PurgeExpired {
                limit: EXPIRE_BATCH,
            })
            .await?
        {
            Reply::Count(n) => Ok(n),
            other => Err(unexpected(other)),
        }
    }
}
