use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tsdb::engine::disk::wal::{
    DEFAULT_BUFFER_CAPACITY, DEFAULT_FLUSH_INTERVAL, DEFAULT_FLUSH_THRESHOLD,
    DEFAULT_GROUP_COMMIT_BYTES, DEFAULT_GROUP_COMMIT_DELAY, DEFAULT_SEGMENT_MAX_BYTES,
    DEFAULT_SYNC_INTERVAL, DEFAULT_USE_WRITEBACK, Durability, GroupCommit, WalConfig,
};
use tsdb::{
    ApiConfig, DEFAULT_DURABILITY, DEFAULT_ENGINE_METRICS_INTERVAL, DEFAULT_MAX_BUFFER_SAMPLES,
    DEFAULT_MAX_DECOMPRESSED_BODY_BYTES, DEFAULT_MAX_REQUEST_BODY_BYTES, DEFAULT_QUERY_LOOKBACK_MS,
    Db, DbConfig, QueryExecutor, router, run_engine_metrics,
};

const DEFAULT_LISTEN_ADDRESS: &str = "127.0.0.1:9090";
const DEFAULT_DATA_DIR: &str = "./data";

#[derive(Parser)]
#[command(version, about = "A Prometheus-compatible time-series database")]
struct Args {
    /// Address and port to serve HTTP on.
    #[arg(long, default_value = DEFAULT_LISTEN_ADDRESS)]
    listen: String,

    /// Directory for data segments.
    #[arg(long, default_value = DEFAULT_DATA_DIR)]
    data_dir: PathBuf,

    /// Directory for the write-ahead log. Defaults to <data-dir>/wal.
    #[arg(long)]
    wal_dir: Option<PathBuf>,

    /// In-memory samples that trigger a flush to a data segment.
    #[arg(long, default_value_t = DEFAULT_MAX_BUFFER_SAMPLES)]
    max_buffer_samples: NonZeroUsize,

    /// What a write waits for before it is acknowledged: none or written.
    #[arg(long, default_value_t = DEFAULT_DURABILITY)]
    durability: Durability,

    /// Maximum age of a sample for plain metric selectors, e.g. 5m or 30s.
    /// Use 0 for exact timestamps.
    #[arg(
        long,
        value_parser = parse_whole_millis,
        default_value_t = humantime::Duration::from(Duration::from_millis(DEFAULT_QUERY_LOOKBACK_MS))
    )]
    query_lookback: humantime::Duration,

    /// Interval between stored engine snapshots, e.g. 10s. Use 0 to keep only live scrapes.
    #[arg(long, default_value_t = humantime::Duration::from(DEFAULT_ENGINE_METRICS_INTERVAL))]
    engine_metrics_interval: humantime::Duration,

    /// Largest request body accepted on any endpoint, as received
    /// (still compressed for remote write). Larger requests get 413.
    #[arg(long, default_value_t = DEFAULT_MAX_REQUEST_BODY_BYTES)]
    max_request_body_bytes: NonZeroUsize,

    /// Largest remote-write body accepted after snappy decompression.
    /// Larger requests get 413.
    #[arg(long, default_value_t = DEFAULT_MAX_DECOMPRESSED_BODY_BYTES)]
    max_decompressed_body_bytes: NonZeroUsize,

    /// Size at which the active WAL segment is closed and a new one started.
    #[arg(long, help_heading = "WAL", default_value_t = DEFAULT_SEGMENT_MAX_BYTES)]
    wal_segment_max_bytes: NonZeroU64,

    /// Longest time buffered WAL records wait before they are written.
    #[arg(
        long,
        help_heading = "WAL",
        value_parser = parse_nonzero_duration,
        default_value_t = humantime::Duration::from(DEFAULT_FLUSH_INTERVAL)
    )]
    wal_flush_interval: humantime::Duration,

    /// Buffered WAL bytes that trigger an immediate write.
    #[arg(long, help_heading = "WAL", default_value_t = DEFAULT_FLUSH_THRESHOLD)]
    wal_flush_threshold_bytes: NonZeroUsize,

    /// Initial capacity of the WAL buffers.
    #[arg(long, help_heading = "WAL", default_value_t = DEFAULT_BUFFER_CAPACITY)]
    wal_buffer_capacity_bytes: NonZeroUsize,

    /// Interval between fdatasync calls on the active WAL segment.
    #[arg(
        long,
        help_heading = "WAL",
        value_parser = parse_nonzero_duration,
        default_value_t = humantime::Duration::from(DEFAULT_SYNC_INTERVAL)
    )]
    wal_sync_interval: humantime::Duration,

    /// Start kernel writeback (sync_file_range) after each WAL write: true or false.
    #[arg(
        long,
        help_heading = "WAL",
        action = clap::ArgAction::Set,
        default_value_t = DEFAULT_USE_WRITEBACK
    )]
    wal_use_writeback: bool,

    /// Longest time a write waits for others to share its WAL write.
    #[arg(
        long,
        help_heading = "WAL",
        value_parser = parse_nonzero_duration,
        default_value_t = humantime::Duration::from(DEFAULT_GROUP_COMMIT_DELAY)
    )]
    wal_group_commit_delay: humantime::Duration,

    /// Buffered WAL bytes above which a write stops waiting for others.
    #[arg(long, help_heading = "WAL", default_value_t = DEFAULT_GROUP_COMMIT_BYTES)]
    wal_group_commit_bytes: NonZeroUsize,

    /// Disable group commit: write each record without waiting for others.
    #[arg(
        long,
        help_heading = "WAL",
        conflicts_with_all = ["wal_group_commit_delay", "wal_group_commit_bytes"]
    )]
    wal_no_group_commit: bool,
}

impl Args {
    fn wal_config(&self) -> Result<WalConfig, Box<dyn std::error::Error>> {
        let wal_dir = self
            .wal_dir
            .clone()
            .unwrap_or_else(|| self.data_dir.join("wal"));
        let group_commit = (!self.wal_no_group_commit).then(|| {
            GroupCommit::new(
                self.wal_group_commit_delay.into(),
                self.wal_group_commit_bytes,
            )
        });
        let wal_config = WalConfig::builder(wal_dir)
            .segment_max_bytes(self.wal_segment_max_bytes)
            .flush_interval(self.wal_flush_interval.into())
            .flush_threshold(self.wal_flush_threshold_bytes)
            .buffer_capacity(self.wal_buffer_capacity_bytes)
            .sync_interval(self.wal_sync_interval.into())
            .use_writeback(self.wal_use_writeback)
            .group_commit(group_commit)
            .build()?;
        Ok(wal_config)
    }

    fn db_config(&self) -> Result<DbConfig, Box<dyn std::error::Error>> {
        let db_config = DbConfig::builder(&self.data_dir)
            .wal_config(self.wal_config()?)
            .max_buffer_samples(self.max_buffer_samples)
            .durability(self.durability)
            .build()?;
        Ok(db_config)
    }

    fn api_config(&self) -> ApiConfig {
        let query_lookback_ms =
            u64::try_from(self.query_lookback.as_millis()).expect("checked by parse_whole_millis");
        ApiConfig::builder()
            .query_lookback_ms(query_lookback_ms)
            .max_request_body_bytes(self.max_request_body_bytes)
            .max_decompressed_body_bytes(self.max_decompressed_body_bytes)
            .build()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let db = Arc::new(Db::open(args.db_config()?)?);
    let query_executor = QueryExecutor::new(tokio::runtime::Handle::current());

    let app = router(Arc::clone(&db), args.api_config(), query_executor);

    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!("listening on {}", listener.local_addr()?);

    let shutdown_token = CancellationToken::new();
    let background_tasks = TaskTracker::new();

    background_tasks.spawn({
        let shutdown_token = shutdown_token.clone();
        async move {
            tokio::select! {
                _ = shutdown_signal() => shutdown_token.cancel(),
                _ = shutdown_token.cancelled() => {}
            }
        }
    });

    background_tasks.spawn(run_engine_metrics(
        Arc::clone(&db),
        args.engine_metrics_interval.into(),
        shutdown_token.clone(),
    ));

    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_token.clone().cancelled_owned())
        .await;

    shutdown_token.cancel();
    background_tasks.close();
    background_tasks.wait().await;
    served?;
    db.shutdown()?;
    Ok(())
}

fn parse_whole_millis(text: &str) -> Result<humantime::Duration, String> {
    let duration: humantime::Duration = text.parse().map_err(|e| format!("{e}"))?;
    if !duration.subsec_nanos().is_multiple_of(1_000_000)
        || u64::try_from(duration.as_millis()).is_err()
    {
        return Err("must be a whole number of milliseconds".into());
    }
    Ok(duration)
}

fn parse_nonzero_duration(text: &str) -> Result<humantime::Duration, String> {
    let duration: humantime::Duration = text.parse().map_err(|e| format!("{e}"))?;
    if duration.is_zero() {
        return Err("must be greater than zero".into());
    }
    Ok(duration)
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .expect("install Ctrl-C handler");
}
