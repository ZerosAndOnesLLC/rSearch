//! Benchmark harness: replays synthetic-but-realistic logs against any
//! `_bulk`-compatible endpoint at a controlled rate, and measures query
//! latency percentiles. Plain HTTP only (benchmarks run on localhost).

mod generator;
mod http;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use clap::{Parser, Subcommand};
use serde_json::json;

use crate::generator::LogGenerator;
use crate::http::HttpClient;

#[derive(Parser)]
#[command(name = "rsearch-bench")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Replay synthetic logs via _bulk at a target rate.
    Ingest {
        #[arg(long, default_value = "http://127.0.0.1:9200")]
        endpoint: String,
        #[arg(long, default_value = "bench-logs")]
        index: String,
        /// Target events per second.
        #[arg(long, default_value_t = 5000)]
        rate: u64,
        #[arg(long, default_value_t = 60)]
        duration_secs: u64,
        #[arg(long, default_value_t = 500)]
        batch: u64,
        #[arg(long, default_value_t = 4)]
        concurrency: usize,
    },
    /// Measure query latency percentiles.
    Query {
        #[arg(long, default_value = "http://127.0.0.1:9200")]
        endpoint: String,
        #[arg(long, default_value = "bench-logs")]
        index: String,
        #[arg(long, default_value_t = 100)]
        iterations: usize,
        /// Use .keyword suffix for keyword term queries (OpenSearch
        /// dynamic-mapping compatibility when no explicit mapping is set).
        #[arg(long, default_value_t = false)]
        keyword_suffix: bool,
        /// Repeat the whole query set this many times and report the
        /// median of each percentile across runs (per-run values kept).
        #[arg(long, default_value_t = 1)]
        runs: usize,
        /// Concurrent clients per query case. `iterations` is the total
        /// request count per case, shared by all clients; `qps` reports
        /// the achieved throughput.
        #[arg(long, default_value_t = 1)]
        concurrency: usize,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Ingest {
            endpoint,
            index,
            rate,
            duration_secs,
            batch,
            concurrency,
        } => ingest(endpoint, index, rate, duration_secs, batch, concurrency).await,
        Command::Query {
            endpoint,
            index,
            iterations,
            keyword_suffix,
            runs,
            concurrency,
        } => {
            let opts = QueryOpts {
                endpoint,
                index,
                iterations,
                keyword_suffix,
                runs,
                concurrency,
            };
            query(opts).await
        }
    }
}

async fn ingest(
    endpoint: String,
    index: String,
    rate: u64,
    duration_secs: u64,
    batch: u64,
    concurrency: usize,
) -> anyhow::Result<()> {
    let client = Arc::new(HttpClient::new());
    let url = format!("{endpoint}/_bulk");
    let sent = Arc::new(AtomicU64::new(0));
    let item_errors = Arc::new(AtomicU64::new(0));
    let request_errors = Arc::new(AtomicU64::new(0));
    let (tx, rx) = tokio::sync::mpsc::channel::<String>(concurrency * 2);
    let rx = Arc::new(tokio::sync::Mutex::new(rx));

    let mut workers = Vec::new();
    for _ in 0..concurrency {
        let client = client.clone();
        let url = url.clone();
        let rx = rx.clone();
        let sent = sent.clone();
        let item_errors = item_errors.clone();
        let request_errors = request_errors.clone();
        workers.push(tokio::spawn(async move {
            loop {
                let body = {
                    let mut rx = rx.lock().await;
                    match rx.recv().await {
                        Some(body) => body,
                        None => break,
                    }
                };
                let docs = body.matches("\"index\"").count() as u64;
                match client.post(&url, body, "application/x-ndjson").await {
                    Ok((status, response)) => {
                        if status != 200 {
                            request_errors.fetch_add(1, Ordering::Relaxed);
                        } else {
                            sent.fetch_add(docs, Ordering::Relaxed);
                            if response.contains("\"errors\":true") {
                                // Count failed items (any status >= 300).
                                let errs = response.matches("\"status\":4").count()
                                    + response.matches("\"status\":5").count();
                                item_errors.fetch_add(errs as u64, Ordering::Relaxed);
                            }
                        }
                    }
                    Err(_) => {
                        request_errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }

    // Rate control: emit batches on an even interval.
    let mut generator = LogGenerator::new(&index);
    let total_batches = rate * duration_secs / batch;
    let interval = Duration::from_secs_f64(batch as f64 / rate as f64);
    let started = Instant::now();
    let mut next = Instant::now();
    for _ in 0..total_batches {
        let body = generator.bulk_body(batch as usize);
        if tx.send(body).await.is_err() {
            break;
        }
        next += interval;
        let now = Instant::now();
        if next > now {
            tokio::time::sleep(next - now).await;
        }
    }
    drop(tx);
    for worker in workers {
        let _ = worker.await;
    }
    let elapsed = started.elapsed().as_secs_f64();
    let sent = sent.load(Ordering::Relaxed);
    println!(
        "{}",
        json!({
            "mode": "ingest",
            "target_rate": rate,
            "achieved_rate": (sent as f64 / elapsed).round(),
            "docs_sent": sent,
            "elapsed_secs": elapsed,
            "item_errors": item_errors.load(Ordering::Relaxed),
            "request_errors": request_errors.load(Ordering::Relaxed),
        })
    );
    Ok(())
}

struct QueryOpts {
    endpoint: String,
    index: String,
    iterations: usize,
    keyword_suffix: bool,
    runs: usize,
    concurrency: usize,
}

/// One case's measurements from one run.
struct CaseRun {
    hits_total: i64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    qps: f64,
}

async fn query(opts: QueryOpts) -> anyhow::Result<()> {
    anyhow::ensure!(opts.iterations > 0, "--iterations must be > 0");
    anyhow::ensure!(opts.runs > 0, "--runs must be > 0");
    anyhow::ensure!(opts.concurrency > 0, "--concurrency must be > 0");
    let client = Arc::new(HttpClient::new());
    let url = Arc::new(format!("{}/{}/_search", opts.endpoint, opts.index));
    let service_field = if opts.keyword_suffix { "service.keyword" } else { "service" };
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;

    let cases = [
        (
            "needle",
            json!({
                "query": {"bool": {"must": [
                    {"term": {service_field: "svc-7"}},
                    {"match": {"message": "timeout"}},
                ]}},
                "size": 10,
            }),
        ),
        (
            "range_scan",
            json!({
                "query": {"range": {"@timestamp": {"gte": now_ms - 600_000, "lte": now_ms}}},
                "size": 100,
            }),
        ),
        (
            "date_histogram",
            json!({
                "size": 0,
                "query": {"match_all": {}},
                "aggs": {
                    "over_time": {"date_histogram": {"field": "@timestamp", "fixed_interval": "60s"}},
                    "by_service": {"terms": {"field": service_field, "size": 20}},
                },
            }),
        ),
    ];

    // runs[case] = one CaseRun per run, in run order.
    let mut per_case: Vec<Vec<CaseRun>> = cases.iter().map(|_| Vec::new()).collect();
    for _ in 0..opts.runs {
        for (slot, (name, body)) in cases.iter().enumerate() {
            let run = run_case(&client, &url, name, Arc::new(body.to_string()), &opts).await?;
            per_case[slot].push(run);
        }
    }

    let mut results = serde_json::Map::new();
    for ((name, _), runs) in cases.iter().zip(per_case) {
        let median = |f: fn(&CaseRun) -> f64| {
            let mut values: Vec<f64> = runs.iter().map(f).collect();
            values.sort_by(f64::total_cmp);
            values[values.len() / 2]
        };
        let per_run: Vec<_> = runs
            .iter()
            .map(|r| json!({"p50_ms": r.p50_ms, "p95_ms": r.p95_ms, "p99_ms": r.p99_ms, "qps": r.qps}))
            .collect();
        results.insert(
            name.to_string(),
            json!({
                "hits_total": runs[0].hits_total,
                "p50_ms": median(|r| r.p50_ms),
                "p95_ms": median(|r| r.p95_ms),
                "p99_ms": median(|r| r.p99_ms),
                "qps": median(|r| r.qps),
                "runs": per_run,
            }),
        );
    }
    println!(
        "{}",
        json!({
            "mode": "query",
            "iterations": opts.iterations,
            "runs": opts.runs,
            "concurrency": opts.concurrency,
            "results": results,
        })
    );
    Ok(())
}

/// Issue `iterations` requests for one case from `concurrency` clients
/// sharing a request counter; latencies are per request.
async fn run_case(
    client: &Arc<HttpClient>,
    url: &Arc<String>,
    name: &'static str,
    body: Arc<String>,
    opts: &QueryOpts,
) -> anyhow::Result<CaseRun> {
    let issued = Arc::new(AtomicU64::new(0));
    let total = opts.iterations as u64;
    let started = Instant::now();
    let mut workers = Vec::with_capacity(opts.concurrency);
    for _ in 0..opts.concurrency {
        let (client, url, body, issued) = (client.clone(), url.clone(), body.clone(), issued.clone());
        workers.push(tokio::spawn(async move {
            let mut latencies_us = Vec::new();
            let mut hits_total = None;
            while issued.fetch_add(1, Ordering::Relaxed) < total {
                let sent = Instant::now();
                let (status, response) = client
                    .post(&url, body.as_str().to_owned(), "application/json")
                    .await
                    .with_context(|| format!("query '{name}' failed"))?;
                anyhow::ensure!(status == 200, "query '{name}' returned {status}: {response}");
                latencies_us.push(sent.elapsed().as_micros() as u64);
                if hits_total.is_none() {
                    hits_total = Some(
                        serde_json::from_str::<serde_json::Value>(&response)
                            .ok()
                            .and_then(|v| v["hits"]["total"]["value"].as_i64())
                            .unwrap_or(-1),
                    );
                }
            }
            Ok::<_, anyhow::Error>((latencies_us, hits_total))
        }));
    }
    let mut latencies_us = Vec::with_capacity(opts.iterations);
    let mut hits_total = -1;
    for worker in workers {
        let (lat, hits) = worker.await.context("query worker panicked")??;
        latencies_us.extend(lat);
        if let Some(h) = hits {
            hits_total = h;
        }
    }
    let wall = started.elapsed().as_secs_f64();
    latencies_us.sort_unstable();
    let pct = |p: f64| {
        let idx = ((latencies_us.len() as f64 * p) as usize).min(latencies_us.len() - 1);
        latencies_us[idx] as f64 / 1000.0
    };
    Ok(CaseRun {
        hits_total,
        p50_ms: pct(0.50),
        p95_ms: pct(0.95),
        p99_ms: pct(0.99),
        qps: (latencies_us.len() as f64 / wall * 10.0).round() / 10.0,
    })
}
