//! rSearch server binary: role-driven node (ingest, search, control)
//! exposing the OpenSearch- and Loki-compatible HTTP APIs.

mod admin_api;
mod alias_api;
mod aliases;
mod allocator;
mod alerts_api;
mod auth;
mod auth_api;
mod bulk_api;
mod bulk_forward;
mod cat_api;
mod cluster_api;
mod control;
mod doc_api;
mod index_settings;
mod index_state;
mod internal_api;
mod lifecycle_api;
mod loki_api;
mod meta_rpc;
mod metrics;
mod placement;
mod reconcile;
mod refresh_api;
mod template_api;
mod routes;
mod search_api;
mod state;
mod webhook;


use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use rsearch_common::config::RsearchConfig;
use rsearch_common::role::{Role, parse_roles};
use rsearch_ingest::{IngestPipeline, PipelineConfig, Wal};
use rsearch_metastore::Metastore;
use tracing::{info, warn};

use crate::state::AppState;

#[derive(Parser, Debug)]
#[command(name = "rsearch", about = "FIPS-compliant log search server")]
struct Cli {
    /// Path to a TOML config file.
    #[arg(long, env = "RSEARCH_CONFIG")]
    config: Option<String>,

    /// Comma-separated roles to run: ingest,search,control (or "all").
    /// Overrides the config file.
    #[arg(long)]
    roles: Option<String>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(clap::Subcommand, Debug)]
enum Command {
    /// Offline metastore tools. Run them with the node stopped; they act
    /// on `<node.data_dir>/meta`.
    Metastore {
        #[command(subcommand)]
        op: MetastoreOp,
    },
}

#[derive(clap::Subcommand, Debug)]
enum MetastoreOp {
    /// Print every row (or one table's) as JSON lines.
    Dump {
        /// Only this table (e.g. streams, splits, nodes, locations).
        #[arg(long)]
        table: Option<String>,
    },
    /// Print one row: a numeric key for id-keyed tables, else a name.
    Get { table: String, key: String },
    /// Quorum lost but this voter survived: make it the only voter of a
    /// NEW cluster on its next start, keeping everything it applied. Every
    /// other node must then wipe `<data_dir>/meta` and rejoin.
    ForceNewCluster {
        /// Confirm (this changes cluster identity).
        #[arg(long)]
        yes: bool,
    },
    /// Every voter lost: rebuild this node's metastore from a backup
    /// (`meta-backup/meta-*.snap`). The node starts a NEW cluster in safe
    /// mode; every other node must wipe `<data_dir>/meta` and rejoin.
    Restore {
        /// Backup snapshot file.
        snapshot: PathBuf,
        /// Replace an existing `<data_dir>/meta`.
        #[arg(long)]
        yes: bool,
    },
}

fn run_metastore_tool(op: MetastoreOp, config: &RsearchConfig) -> anyhow::Result<()> {
    let meta_dir = PathBuf::from(&config.node.data_dir).join("meta");
    match op {
        MetastoreOp::Dump { table } => {
            let stdout = std::io::stdout();
            let mut out = stdout.lock();
            rsearch_metastore::offline::dump(&meta_dir, table.as_deref(), &mut out)?;
        }
        MetastoreOp::Get { table, key } => match rsearch_metastore::offline::get(&meta_dir, &table, &key)? {
            Some(value) => println!("{value}"),
            None => anyhow::bail!("no row '{key}' in {table}"),
        },
        MetastoreOp::ForceNewCluster { yes } => {
            anyhow::ensure!(yes, "force-new-cluster creates a new cluster identity; re-run with --yes");
            // Applies the surviving log, then the node starts a new cluster
            // in safe mode.
            rsearch_metastore::offline::force_new_cluster(&meta_dir)?;
            println!(
                "{} will form a new single-voter cluster on its next start, in safe mode. Wipe \
                 <data_dir>/meta on every other node and restart them with cluster.seed_nodes \
                 pointing here; then set the voters (PUT /_rsearch/cluster/voters) and, once every \
                 node has rejoined, leave safe mode (DELETE /_rsearch/cluster/safe_mode).",
                meta_dir.display()
            );
        }
        MetastoreOp::Restore { snapshot, yes } => {
            rsearch_metastore::offline::restore(&meta_dir, &snapshot, yes)?;
            println!(
                "restored {} from {}. The node starts a new cluster in safe mode (no GC, \
                 retention, merges or orphan sweeps) and re-registers newer split files; check \
                 GET /_rsearch/cluster/safe_mode. Wipe <data_dir>/meta on every other node and \
                 rejoin them.",
                meta_dir.display(),
                snapshot.display()
            );
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    rsearch_common::telemetry::init();
    allocator::enable_background_purge();

    let config = RsearchConfig::load(cli.config.as_deref()).context("loading configuration")?;
    if let Some(Command::Metastore { op }) = cli.command {
        return run_metastore_tool(op, &config);
    }
    let roles: Vec<Role> = match cli.roles.as_deref() {
        Some(s) => parse_roles(s).map_err(|e| anyhow::anyhow!(e))?,
        None => config.node.roles.clone(),
    };

    info!(
        node_id = %config.node_id(),
        roles = %roles.iter().map(ToString::to_string).collect::<Vec<_>>().join(","),
        bind = %config.http.bind_addr,
        version = env!("CARGO_PKG_VERSION"),
        "starting rsearch"
    );

    // Every multi-node cluster authenticates peer traffic (Raft,
    // metastore forwarding, object transfer) with the cluster token and
    // needs an address peers can dial: a wildcard advertise address would
    // make a node dial itself.
    let advertise = config.advertise_url();
    if config.cluster.is_multi_node() {
        if config.cluster.internal_token.is_empty() {
            anyhow::bail!(
                "a multi-node cluster requires cluster.internal_token \
                 (generate one with `openssl rand -hex 32`); for a single node set \
                 cluster.bootstrap_single_node = true"
            );
        }
        let dialable = url::Url::parse(&advertise)
            .ok()
            .and_then(|u| {
                u.host().map(|h| match h {
                    url::Host::Ipv4(ip) => !ip.is_unspecified(),
                    url::Host::Ipv6(ip) => !ip.is_unspecified(),
                    url::Host::Domain(_) => true,
                })
            })
            .unwrap_or(false);
        if !dialable {
            anyhow::bail!(
                "a multi-node cluster requires a peer-dialable node.advertise_addr \
                 (got '{advertise}'; 0.0.0.0/[::] is not dialable)"
            );
        }
    }
    let peer_ca = (!config.cluster.peer_ca_file.is_empty()).then_some(config.cluster.peer_ca_file.as_str());
    let meta_client = rsearch_storage::PeerClient::new(&config.cluster.internal_token, peer_ca)
        .map_err(|e| anyhow::anyhow!(e))
        .context("building metastore peer client")?;

    // Serve the metastore's node-to-node endpoints before anything else:
    // forming a cluster, joining one, and catching up all need peers to
    // reach this node while the rest of it is still starting.
    let meta_state = meta_rpc::MetaRpcState {
        metastore: std::sync::Arc::new(std::sync::OnceLock::new()),
        token_digest: (!config.cluster.internal_token.is_empty())
            .then(|| rsearch_common::crypto::token_digest(&config.cluster.internal_token)),
        backup_dir: PathBuf::from(&config.node.data_dir).join("meta-backup"),
        backup_keep: config.metastore.backup_keep,
    };
    let swap = meta_rpc::SwapRouter::new(meta_rpc::starting_router(meta_rpc::router(meta_state.clone())));
    let app = swap
        .app()
        .layer(axum::middleware::map_response(routes::method_not_allowed_body));
    let server = spawn_http(&config, app).await?;

    let data_dir = PathBuf::from(&config.node.data_dir);
    let metastore = Metastore::open(
        rsearch_metastore::MetastoreOptions {
            node_id: config.node_id(),
            advertise_addr: advertise.clone(),
            meta_dir: data_dir.join("meta"),
            seed_nodes: config.cluster.seed_nodes.clone(),
            initial_voters: config.cluster.initial_voters.clone(),
            bootstrap_single_node: config.cluster.bootstrap_single_node,
            heartbeat_ms: config.metastore.heartbeat_ms,
            election_timeout_ms: config.metastore.election_timeout_ms,
            snapshot_every_logs: config.metastore.snapshot_every_logs,
            write_timeout: Duration::from_secs(config.metastore.write_timeout_secs),
            read_index_timeout: Duration::from_secs(config.metastore.read_index_timeout_secs),
        },
        std::sync::Arc::new(meta_rpc::HttpPeerTransport::new(meta_client)),
    )
    .await
    .context("opening metastore")?;
    let _ = meta_state.metastore.set(metastore.clone());
    // Everything below reads cluster state: wait for this replica to
    // catch up (retrying in-process — a quorum that is still forming must
    // not turn into a container crash loop, #14).
    while let Err(e) = metastore.wait_ready(Duration::from_secs(30)).await {
        warn!(error = %e, "waiting for the metastore (quorum forming or replica catching up)");
    }
    let mut reconcile_metrics: Option<std::sync::Arc<reconcile::ReconcileMetrics>> = None;
    let storage: std::sync::Arc<dyn rsearch_storage::Storage> =
        if config.storage.backend == "replicated" {
            if !config.cluster.is_multi_node() && config.storage.replication_factor > 1 {
                anyhow::bail!(
                    "storage.backend = \"replicated\" with replication_factor > 1 needs a \
                     multi-node cluster (cluster.seed_nodes / initial_voters)"
                );
            }
            let ca = (!config.cluster.peer_ca_file.is_empty())
                .then_some(config.cluster.peer_ca_file.as_str());
            // Reconcile local files with the metastore, at startup and
            // periodically: re-announce copies the placement table still
            // knows (a node rejoining after registry expiry has real
            // copies on disk but may have lost its rows), delete orphaned
            // files whose splits were GC'd while this node was
            // unreachable (#16), and drop placement rows whose file is
            // gone from local disk — a replaced data volume otherwise
            // leaves phantom rows that hide under-replication from
            // repair (#44).
            let rm = std::sync::Arc::new(reconcile::ReconcileMetrics::default());
            reconcile_metrics = Some(rm.clone());
            reconcile::spawn(
                rsearch_storage::FsStorage::new(config.storage.root.clone()),
                metastore.clone(),
                config.node_id(),
                rm,
                Duration::from_secs_f64(config.control.reconcile_verify_min_age_secs),
            );
            std::sync::Arc::new(rsearch_storage::ReplicatedStorage::new(
                rsearch_storage::FsStorage::new(config.storage.root.clone()),
                std::sync::Arc::new(placement::MetastorePlacement::new(metastore.clone())),
                rsearch_storage::PeerClient::new(&config.cluster.internal_token, ca)
                    .map_err(|e| anyhow::anyhow!(e))
                    .context("building peer client")?,
                config.node_id(),
                config.storage.replication_factor,
                config.storage.effective_write_quorum(),
            ))
        } else {
            rsearch_storage::from_config(&config.storage)
                .await
                .context("initializing storage backend")?
        };

    // Ingest role: open the WAL (replaying unpublished docs) and start the
    // indexer pipeline.
    let pipeline = if roles.contains(&Role::Ingest) {

        let (wal, replayed) = Wal::open(
            data_dir.join("wal"),
            config.ingest.wal_segment_mb << 20,
        )
        .context("opening WAL")?;
        let pipeline = IngestPipeline::new(
            PipelineConfig {
                max_batch_docs: config.ingest.max_batch_docs,
                max_batch_secs: config.ingest.max_batch_secs,
                document_max_batch_secs: config.ingest.document_max_batch_secs,
                queue_capacity: config.ingest.queue_capacity,
                queue_wait: std::time::Duration::from_secs(config.ingest.queue_wait_secs),
                work_dir: data_dir.join("staging"),
                memory_budget: config.ingest.memory_budget_mb << 20,
                node_id: config.node_id(),
            },
            storage.clone(),
            metastore.clone(),
            std::sync::Arc::new(wal),
        );
        let replay_count = pipeline
            .replay(replayed)
            .await
            .context("replaying WAL into pipeline")?;
        if replay_count > 0 {
            info!(replay_count, "WAL replay complete");
        }
        // Load routing rules before any ingest endpoint or input starts,
        // so startup-window docs are routed correctly.
        pipeline
            .warm_routing_rules()
            .await
            .context("loading routing rules")?;
        rsearch_ingest::spawn_inputs(&config.inputs, pipeline.clone())
            .await
            .map_err(|e| anyhow::anyhow!(e))
            .context("starting log inputs")?;
        Some(pipeline)
    } else {
        None
    };

    // One split cache per node, shared by the search and control roles:
    // cache_max_mb is the node's whole budget, so two roles must not each
    // claim it in full (issue #18). Control's merge/compaction reads do
    // not go through it (scan readers have private caches, #89); its
    // alert searches do.
    // Ingest nodes need it too: document-mode read-modify-write ops
    // (update, create, GET /_doc) look documents up through a searcher.
    let needs_cache = roles.contains(&Role::Search)
        || roles.contains(&Role::Control)
        || roles.contains(&Role::Ingest);
    let split_cache = if needs_cache {
        let cache_dir = PathBuf::from(&config.node.data_dir).join("cache");
        // Earlier releases gave control its own budget-sized cache here;
        // reclaim the dead directory rather than let it sit at up to a
        // full cache_max_mb of disk.
        match std::fs::remove_dir_all(cache_dir.join("control")) {
            Ok(()) => info!("removed legacy control split cache"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!(error = %e, "removing legacy control split cache failed"),
        }
        Some(std::sync::Arc::new(
            rsearch_index::SplitCache::with_options(rsearch_index::CacheOptions {
                root: Some(cache_dir.join("splits")),
                disk_bytes: config.search.cache_max_mb << 20,
                memory_bytes: config.search.memory_cache_mb << 20,
                block_size: rsearch_index::DEFAULT_BLOCK_SIZE,
            })
            .context("initializing split cache")?,
        ))
    } else {
        None
    };

    // Stateless search service over the shared cache: serves /_search on
    // search nodes and document lookups (update/create/GET) on ingest
    // nodes — the same instance when a node runs both roles.
    let lookup = if roles.contains(&Role::Search) || roles.contains(&Role::Ingest) {
        Some(std::sync::Arc::new(rsearch_search::SearchService::new(
            metastore.clone(),
            storage.clone(),
            split_cache.clone().expect("split cache exists for search/ingest roles"),
        )))
    } else {
        None
    };
    let search = if roles.contains(&Role::Search) {
        lookup.clone()
    } else {
        None
    };

    // Control role: contend for leadership and run background jobs. The
    // metrics handle is shared with /metrics via AppState.
    let control_metrics = if roles.contains(&Role::Control) {
        let metrics = std::sync::Arc::new(metrics::ControlMetrics::default());
        let plane = control::ControlPlane::new(
            &config,
            metastore.clone(),
            storage.clone(),
            split_cache.clone().expect("split cache exists for control role"),
            metrics.clone(),
        )
        .context("initializing control plane")?;
        tokio::spawn(plane.run());
        Some(metrics)
    } else {
        None
    };

    // Every node heartbeats its liveness row; the response carries the
    // draining flag so an operator drain reaches the node within one beat.
    let draining_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let metastore = metastore.clone();
        let node_id = config.node_id();
        let role_names: Vec<String> = roles.iter().map(ToString::to_string).collect();
        let address = config.advertise_url();
        let draining_flag = draining_flag.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                match metastore
                    .heartbeat(&node_id, &role_names, Some(&address))
                    .await
                {
                    Ok(draining) => {
                        use std::sync::atomic::Ordering;
                        if draining != draining_flag.swap(draining, Ordering::Relaxed) {
                            if draining {
                                warn!("node is draining: refusing new bulk ingest");
                            } else {
                                info!("drain cancelled: accepting bulk ingest again");
                            }
                        }
                    }
                    Err(e) => warn!(error = %e, "heartbeat failed"),
                }
            }
        });
    }

    let shutdown_pipeline = pipeline.clone();
    let mut state = AppState::new(&config, &roles, metastore.clone(), pipeline, search);
    state.doc_lookup = lookup;
    state.draining = draining_flag;
    state.control = control_metrics;
    state.reconcile = reconcile_metrics;
    state.split_cache = split_cache;
    // Bulk handoff between ingest peers needs the cluster token both to
    // authenticate outbound handoffs and to verify inbound ones; without
    // a token the node simply indexes everything it receives itself.
    if roles.contains(&Role::Ingest) && !config.cluster.internal_token.is_empty() {
        state.bulk_forward = Some(std::sync::Arc::new(bulk_forward::BulkForwarder::new(
            state.metastore.clone(),
            rsearch_storage::PeerClient::new(
                &config.cluster.internal_token,
                (!config.cluster.peer_ca_file.is_empty())
                    .then_some(config.cluster.peer_ca_file.as_str()),
            )
            .map_err(|e| anyhow::anyhow!(e))
            .context("building bulk handoff peer client")?,
            config.node_id(),
            rsearch_common::crypto::token_digest(&config.cluster.internal_token),
            config.ingest.balance_bulk,
        )));
    }
    // `_refresh` (#80) must reach every ingest node's buffer from
    // whichever node took the request, so the fan-out client exists on
    // every node with a cluster token; without one the node flushes only
    // its own buffer (a single-node deployment).
    if !config.cluster.internal_token.is_empty() {
        state.refresh_peers = Some(std::sync::Arc::new(refresh_api::RefreshPeers::new(
            state.metastore.clone(),
            rsearch_storage::PeerClient::new(
                &config.cluster.internal_token,
                (!config.cluster.peer_ca_file.is_empty())
                    .then_some(config.cluster.peer_ca_file.as_str()),
            )
            .map_err(|e| anyhow::anyhow!(e))
            .context("building refresh peer client")?,
            config.node_id(),
            rsearch_common::crypto::token_digest(&config.cluster.internal_token),
        )));
    }
    if config.storage.backend == "replicated" {
        state.internal = Some(std::sync::Arc::new(internal_api::InternalState {
            fs: rsearch_storage::FsStorage::new(config.storage.root.clone()),
            token_digest: rsearch_common::crypto::token_digest(&config.cluster.internal_token),
            metastore: state.metastore.clone(),
            node_id: config.node_id(),
            client: rsearch_storage::PeerClient::new(
                &config.cluster.internal_token,
                (!config.cluster.peer_ca_file.is_empty())
                    .then_some(config.cluster.peer_ca_file.as_str()),
            )
            .map_err(|e| anyhow::anyhow!(e))
            .context("building peer client")?,
        }));
    }
    state.auth.spawn_refresher(state.metastore.clone());
    swap.install(routes::router(state).merge(meta_rpc::router(meta_state)));
    info!("node started");
    let mut server = server;
    tokio::select! {
        result = &mut server => {
            result.context("http server task")??;
        }
        signal = shutdown_signal() => {
            // Graceful stop (#102): stop taking requests, publish every
            // buffered batch so the WAL has nothing left to replay, then
            // leave the metastore cleanly. As PID 1 in a container an
            // unhandled SIGTERM is ignored, which turned every stop into a
            // hard kill after the runtime's timeout.
            info!(signal, "shutting down");
            server.abort();
            if let Some(pipeline) = &shutdown_pipeline {
                pipeline.shutdown(SHUTDOWN_FLUSH_LIMIT).await;
            }
        }
    }
    metastore.shutdown().await;
    info!("node stopped");
    Ok(())
}

/// How long a graceful shutdown waits for buffered batches to publish;
/// anything still unpublished is WAL-durable and replays on restart.
const SHUTDOWN_FLUSH_LIMIT: Duration = Duration::from_secs(30);

/// Resolves on SIGTERM or SIGINT (Ctrl-C), naming the signal.
async fn shutdown_signal() -> &'static str {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(e) => {
                warn!(error = %e, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => "SIGINT",
        _ = term => "SIGTERM",
    }
}

/// Bind the HTTP(S) listener and serve `app` in the background.
async fn spawn_http(
    config: &RsearchConfig,
    app: axum::Router,
) -> anyhow::Result<tokio::task::JoinHandle<anyhow::Result<()>>> {
    if config.http.tls.enabled {
        let tls_config =
            rsearch_common::tls::fips_server_config(&config.http.tls.cert_path, &config.http.tls.key_path)?;
        let addr: std::net::SocketAddr = config
            .http
            .bind_addr
            .parse()
            .with_context(|| format!("parsing bind address {}", config.http.bind_addr))?;
        info!(fips = true, "listening on https://{addr}");
        let server = axum_server::bind_rustls(addr, axum_server::tls_rustls::RustlsConfig::from_config(tls_config));
        Ok(tokio::spawn(async move {
            server
                .serve(app.into_make_service())
                .await
                .context("serving https")
        }))
    } else {
        let listener = tokio::net::TcpListener::bind(&config.http.bind_addr)
            .await
            .with_context(|| format!("binding {}", config.http.bind_addr))?;
        info!("listening on http://{} (TLS disabled — dev only)", config.http.bind_addr);
        Ok(tokio::spawn(async move { axum::serve(listener, app).await.context("serving http") }))
    }
}
