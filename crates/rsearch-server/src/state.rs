use std::sync::Arc;

use rsearch_common::config::RsearchConfig;
use rsearch_common::role::Role;
use rsearch_ingest::IngestPipeline;
use rsearch_metastore::Metastore;
use rsearch_search::SearchService;

/// Shared server state available to all handlers.
#[derive(Clone)]
pub struct AppState {
    pub cluster_name: String,
    pub node_id: String,
    pub roles: Arc<Vec<Role>>,
    pub metastore: Metastore,
    /// Present only on nodes running the ingest role.
    pub pipeline: Option<IngestPipeline>,
    /// Present only on nodes running the search role.
    pub search: Option<Arc<SearchService>>,
    /// Document lookups for the write path (update/create/GET /_doc):
    /// present on ingest and search nodes (the same instance as `search`
    /// when both roles run).
    pub doc_lookup: Option<Arc<SearchService>>,
    pub auth: crate::auth::AuthState,
    /// Mirror of control.allow_insecure_webhooks for the alerts API.
    pub allow_insecure_webhooks: bool,
    /// Mirror of `ingest.auto_create_index` (OpenSearch's
    /// `action.auto_create_index`): whether a write to a missing index
    /// creates it (issue #87).
    pub auto_create_index: Arc<String>,
    pub cors_allow_origin: String,
    /// How long `?refresh` / `_refresh` waits for every live node's
    /// metastore replica to apply what the flush published.
    pub refresh_sync_timeout: std::time::Duration,
    /// Default batch age (seconds) of (log, document) indices: what an
    /// unset `index.refresh_interval` means, reported by
    /// `GET _settings?include_defaults`.
    pub default_refresh_secs: (u64, u64),
    /// Where this node keeps metastore backups (for the backup-age metric).
    pub backup_dir: std::path::PathBuf,
    /// Peer-transfer state, present only on replicated-backend nodes.
    pub internal: Option<Arc<crate::internal_api::InternalState>>,
    /// Bulk handoff between ingest peers (#19). Present on ingest nodes
    /// with a cluster token; whether this node *initiates* handoffs is
    /// its `ingest.balance_bulk` setting.
    pub bulk_forward: Option<Arc<crate::bulk_forward::BulkForwarder>>,
    /// `_refresh` fan-out to ingest peers (#80). Present on every node
    /// with a cluster token.
    pub refresh_peers: Option<Arc<crate::refresh_api::RefreshPeers>>,
    /// Set when the operator drains this node (learned via heartbeat):
    /// bulk ingest is refused so the WAL empties out ahead of shutdown.
    pub draining: Arc<std::sync::atomic::AtomicBool>,
    /// Repair/drain/leadership counters for /metrics, shared with the
    /// control loop. Present only on nodes running the control role.
    pub control: Option<Arc<crate::metrics::ControlMetrics>>,
    /// Reconcile sweep counters for /metrics, shared with the reconcile
    /// loop. Present only on replicated-backend nodes.
    pub reconcile: Option<Arc<crate::reconcile::ReconcileMetrics>>,
    /// The node's split block cache, for `/metrics`; present on nodes
    /// with a search, ingest or control role.
    pub split_cache: Option<Arc<rsearch_index::SplitCache>>,
    /// Short-TTL cache of every stream's name and state (closed, blocks)
    /// for wildcard resolution and enforcement — an `_msearch` refresh
    /// resolves `logs-*` once per TTL instead of one `list_streams` query
    /// per header/body pair per viewer. Set to None to drop it.
    #[allow(clippy::type_complexity)]
    pub stream_names:
        Arc<std::sync::Mutex<Option<(Arc<crate::index_state::StreamCatalog>, std::time::Instant)>>>,
    /// The alias map, tagged with the metastore alias generation it was
    /// read at (see `cached_aliases`).
    #[allow(clippy::type_complexity)]
    pub aliases: Arc<std::sync::Mutex<Option<(u64, Arc<crate::aliases::AliasMap>)>>>,
    /// Every index template, tagged with the metastore template generation
    /// it was read at (see `cached_templates`).
    #[allow(clippy::type_complexity)]
    pub templates: Arc<std::sync::Mutex<Option<(u64, Arc<rsearch_metastore::TemplateSet>)>>>,
    /// Stream → keyword-mapped field names (its Loki "labels"), cached
    /// briefly: the Loki endpoints and every tail poll would otherwise
    /// hit the metastore once per stream per request.
    #[allow(clippy::type_complexity)]
    pub label_fields: Arc<
        std::sync::Mutex<
            std::collections::HashMap<String, (Arc<Vec<String>>, std::time::Instant)>,
        >,
    >,
}

impl AppState {
    pub fn new(
        config: &RsearchConfig,
        roles: &[Role],
        metastore: Metastore,
        pipeline: Option<IngestPipeline>,
        search: Option<Arc<SearchService>>,
    ) -> Self {
        Self {
            cluster_name: config.node.cluster_name.clone(),
            node_id: config.node_id(),
            roles: Arc::new(roles.to_vec()),
            metastore,
            pipeline,
            search,
            doc_lookup: None,
            auth: crate::auth::AuthState::default(),
            allow_insecure_webhooks: config.control.allow_insecure_webhooks,
            auto_create_index: Arc::new(config.ingest.auto_create_index.clone()),
            cors_allow_origin: config.http.cors_allow_origin.clone(),
            backup_dir: std::path::PathBuf::from(&config.node.data_dir).join("meta-backup"),
            refresh_sync_timeout: std::time::Duration::from_millis(
                config.metastore.refresh_wait_timeout_ms,
            ),
            default_refresh_secs: (
                config.ingest.max_batch_secs.max(1),
                config.ingest.document_max_batch_secs.max(1),
            ),
            internal: None,
            bulk_forward: None,
            refresh_peers: None,
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            control: None,
            reconcile: None,
            split_cache: None,
            stream_names: Arc::new(std::sync::Mutex::new(None)),
            aliases: Arc::new(std::sync::Mutex::new(None)),
            templates: Arc::new(std::sync::Mutex::new(None)),
            label_fields: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }

    /// A stream's keyword-mapped field names, cached for a few seconds.
    /// Missing streams resolve to an empty list (not an error).
    pub async fn cached_label_fields(&self, stream: &str) -> Arc<Vec<String>> {
        const TTL: std::time::Duration = std::time::Duration::from_secs(10);
        if let Some((fields, at)) = self.label_fields.lock().unwrap().get(stream)
            && at.elapsed() < TTL
        {
            return fields.clone();
        }
        let fields: Arc<Vec<String>> = Arc::new(match self.metastore.get_stream(stream).await {
            Ok(record) => {
                let mut fields: Vec<String> = record
                    .mapping
                    .get("properties")
                    .and_then(serde_json::Value::as_object)
                    .map(|props| {
                        props
                            .iter()
                            .filter(|(_, spec)| {
                                spec.get("type").and_then(serde_json::Value::as_str)
                                    == Some("keyword")
                            })
                            .map(|(name, _)| name.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                fields.sort();
                fields
            }
            Err(_) => Vec::new(),
        });
        let mut cache = self.label_fields.lock().unwrap();
        if cache.len() > 10_000 {
            cache.clear();
        }
        cache.insert(stream.to_string(), (fields.clone(), std::time::Instant::now()));
        fields
    }

    /// All stream names, cached briefly (see `stream_names`).
    pub async fn cached_stream_names(
        &self,
    ) -> Result<Arc<Vec<String>>, rsearch_metastore::MetastoreError> {
        Ok(self.cached_catalog().await?.names.clone())
    }

    /// Every stream's name and state, cached briefly (see `stream_names`).
    pub async fn cached_catalog(
        &self,
    ) -> Result<Arc<crate::index_state::StreamCatalog>, rsearch_metastore::MetastoreError> {
        const TTL: std::time::Duration = std::time::Duration::from_secs(5);
        if let Some((catalog, at)) = self.stream_names.lock().unwrap().as_ref()
            && at.elapsed() < TTL
        {
            return Ok(catalog.clone());
        }
        let records = self.metastore.list_streams().await?;
        let catalog = Arc::new(crate::index_state::StreamCatalog::from_records(&records));
        *self.stream_names.lock().unwrap() = Some((catalog.clone(), std::time::Instant::now()));
        Ok(catalog)
    }

    /// Record a security-relevant event to the `rsearch-audit` stream
    /// (when this node ingests) and the process log.
    pub async fn audit(&self, action: &str, subject: &str, detail: &str) {
        tracing::info!(action, subject, detail, "audit");
        if let Some(pipeline) = &self.pipeline {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let doc = serde_json::json!({
                "@timestamp": now_ms,
                "action": action,
                "subject": subject,
                "detail": detail,
                "node": self.node_id,
                "source": "audit",
            });
            let _ = pipeline.ingest_external("rsearch-audit", vec![doc]).await;
        }
    }
}
