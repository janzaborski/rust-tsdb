use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;
use tsdb::engine::disk::segment::{DEFAULT_SEGMENT_MMAP_CACHE_SIZE, SegmentStoreConfig};
use tsdb::engine::disk::wal::{
    DEFAULT_WAL_BUFFER_CAPACITY, DEFAULT_WAL_FLUSH_INTERVAL, DEFAULT_WAL_FLUSH_THRESHOLD,
    DEFAULT_WAL_GROUP_COMMIT_BYTES, DEFAULT_WAL_GROUP_COMMIT_DELAY, DEFAULT_WAL_SEGMENT_MAX_BYTES,
    DEFAULT_WAL_SYNC_INTERVAL, DEFAULT_WAL_USE_WRITEBACK, Durability, GroupCommit, WalConfig,
};
use tsdb::{
    ApiConfig, DEFAULT_BUFFER_FLUSH_THRESHOLD_SAMPLES, DEFAULT_DURABILITY,
    DEFAULT_ENGINE_METRICS_INTERVAL, DEFAULT_MAX_BUFFER_SAMPLES,
    DEFAULT_MAX_DECOMPRESSED_BODY_BYTES, DEFAULT_MAX_QUERY_POINTS, DEFAULT_MAX_QUERY_SAMPLES,
    DEFAULT_MAX_QUEUED_QUERIES, DEFAULT_MAX_REQUEST_BODY_BYTES, DEFAULT_QUERY_LOOKBACK_MS,
    DEFAULT_QUERY_QUEUE_TIMEOUT, DEFAULT_QUERY_TIMEOUT, DEFAULT_RETENTION_INTERVAL,
    DEFAULT_SEGMENT_FLUSH_INTERVAL, DbConfig, QueryConfig, ServerConfig, ServerRuntime,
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
    #[arg(long, default_value_t = DEFAULT_BUFFER_FLUSH_THRESHOLD_SAMPLES)]
    buffer_flush_threshold_samples: NonZeroUsize,

    /// Longest time a sample stays only in memory and the WAL before it is flushed
    /// to a data segment, e.g. 10m. Use "none" to flush only when the buffer is full.
    #[arg(long, default_value_t = OptionalDuration(DEFAULT_SEGMENT_FLUSH_INTERVAL))]
    segment_flush_interval: OptionalDuration,

    /// Show samples up to this age (e.g. 7d). Omit to keep all data.
    /// Fully expired segments are permanently deleted.
    #[arg(long, value_parser = parse_whole_millis)]
    retention: Option<humantime::Duration>,

    /// What a write waits for before it is acknowledged: none or written.
    #[arg(long, default_value_t = DEFAULT_DURABILITY)]
    durability: Durability,

    /// Buffered samples above which writes are refused with 503 until a flush
    /// catches up. Must not be below --buffer-flush-threshold-samples.
    #[arg(long, default_value_t = DEFAULT_MAX_BUFFER_SAMPLES)]
    max_buffer_samples: NonZeroUsize,

    /// Maximum age of a sample for plain metric selectors, e.g. 5m or 30s.
    /// Use 0 for exact timestamps.
    #[arg(
        long,
        value_parser = parse_whole_millis,
        default_value_t = humantime::Duration::from(Duration::from_millis(DEFAULT_QUERY_LOOKBACK_MS))
    )]
    query_lookback: humantime::Duration,

    /// Interval between stored engine snapshots, e.g. 10s. Use "none" to keep only live scrapes.
    #[arg(long, default_value_t = OptionalDuration(DEFAULT_ENGINE_METRICS_INTERVAL))]
    engine_metrics_interval: OptionalDuration,

    /// Worker threads that run queries. Defaults to half the CPUs, at least one.
    #[arg(long)]
    query_threads: Option<NonZeroUsize>,

    /// Longest a query may wait for a query thread, e.g. 10s. Longer ones get 503.
    /// Use "none" to wait as long as the client does.
    #[arg(long, default_value_t = OptionalDuration(DEFAULT_QUERY_QUEUE_TIMEOUT))]
    query_queue_timeout: OptionalDuration,

    /// Longest a query may run once it has a thread, e.g. 2m. Longer ones get 503
    /// with errorType "timeout". Use "none" for no limit: a query always stops when its
    /// client disconnects, and a request can set its own limit with `timeout`.
    #[arg(long, default_value_t = OptionalDuration(DEFAULT_QUERY_TIMEOUT))]
    query_timeout: OptionalDuration,

    /// Samples one query may load, 16 bytes each. A larger query gets 422.
    #[arg(long, default_value_t = DEFAULT_MAX_QUERY_SAMPLES)]
    max_query_samples: NonZeroUsize,

    /// Result points one query may return in its response. A larger query gets 422.
    #[arg(long, default_value_t = DEFAULT_MAX_QUERY_POINTS)]
    max_query_points: NonZeroUsize,

    /// Largest request body accepted on any endpoint, as received
    /// (still compressed for remote write). Larger requests get 413.
    #[arg(long, default_value_t = DEFAULT_MAX_REQUEST_BODY_BYTES)]
    max_request_body_bytes: NonZeroUsize,

    /// Largest remote-write body accepted after snappy decompression.
    /// Larger requests get 413.
    #[arg(long, default_value_t = DEFAULT_MAX_DECOMPRESSED_BODY_BYTES)]
    max_decompressed_body_bytes: NonZeroUsize,

    /// Queries that may wait for a query thread; more are refused with 503.
    /// Use 0 to refuse any query that finds every thread busy.
    #[arg(long, default_value_t = DEFAULT_MAX_QUEUED_QUERIES)]
    max_queued_queries: usize,

    /// Size at which the active WAL segment is closed and a new one started.
    #[arg(long, help_heading = "WAL", default_value_t = DEFAULT_WAL_SEGMENT_MAX_BYTES)]
    wal_segment_max_bytes: NonZeroU64,

    /// Longest time buffered WAL records wait before they are written.
    #[arg(
        long,
        help_heading = "WAL",
        value_parser = parse_nonzero_duration,
        default_value_t = humantime::Duration::from(DEFAULT_WAL_FLUSH_INTERVAL)
    )]
    wal_flush_interval: humantime::Duration,

    /// Buffered WAL bytes that trigger an immediate write.
    #[arg(long, help_heading = "WAL", default_value_t = DEFAULT_WAL_FLUSH_THRESHOLD)]
    wal_flush_threshold_bytes: NonZeroUsize,

    /// Initial capacity of the WAL buffers.
    #[arg(long, help_heading = "WAL", default_value_t = DEFAULT_WAL_BUFFER_CAPACITY)]
    wal_buffer_capacity_bytes: NonZeroUsize,

    /// Interval between fdatasync calls on the active WAL segment.
    #[arg(
        long,
        help_heading = "WAL",
        value_parser = parse_nonzero_duration,
        default_value_t = humantime::Duration::from(DEFAULT_WAL_SYNC_INTERVAL)
    )]
    wal_sync_interval: humantime::Duration,

    /// Start kernel writeback (sync_file_range) after each WAL write: true or false.
    #[arg(
        long,
        help_heading = "WAL",
        action = clap::ArgAction::Set,
        default_value_t = DEFAULT_WAL_USE_WRITEBACK
    )]
    wal_use_writeback: bool,

    /// Longest time a write waits for others to share its WAL write.
    #[arg(
        long,
        help_heading = "WAL",
        value_parser = parse_nonzero_duration,
        default_value_t = humantime::Duration::from(DEFAULT_WAL_GROUP_COMMIT_DELAY)
    )]
    wal_group_commit_delay: humantime::Duration,

    /// Buffered WAL bytes above which a write stops waiting for others.
    #[arg(long, help_heading = "WAL", default_value_t = DEFAULT_WAL_GROUP_COMMIT_BYTES)]
    wal_group_commit_bytes: NonZeroUsize,

    /// Disable group commit: write each record without waiting for others.
    #[arg(
        long,
        help_heading = "WAL",
        conflicts_with_all = ["wal_group_commit_delay", "wal_group_commit_bytes"]
    )]
    wal_no_group_commit: bool,

    /// Maximum number of memory-mapped data segments kept open in the read cache.
    #[arg(long, default_value_t = DEFAULT_SEGMENT_MMAP_CACHE_SIZE)]
    segment_mmap_cache_size: NonZeroUsize,

    /// Interval between background retention cleanup passes.
    #[arg(
    long,
    value_parser = parse_nonzero_duration,
    default_value_t = humantime::Duration::from(DEFAULT_RETENTION_INTERVAL)
)]
    retention_interval: humantime::Duration,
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

    fn segment_store_config(&self) -> SegmentStoreConfig {
        SegmentStoreConfig::builder(&self.data_dir)
            .mmap_cache_size(self.segment_mmap_cache_size)
            .build()
    }

    fn db_config(&self) -> Result<DbConfig, Box<dyn std::error::Error>> {
        let mut builder = DbConfig::builder(&self.data_dir)
            .segment_store_config(self.segment_store_config())
            .wal_config(self.wal_config()?)
            .buffer_flush_threshold_samples(self.buffer_flush_threshold_samples)
            .durability(self.durability)
            .segment_flush_interval(self.segment_flush_interval.into_option())
            .retention_interval(self.retention_interval.into())
            .max_buffer_samples(self.max_buffer_samples);

        if let Some(retention) = self.retention {
            builder = builder.retention(retention.into());
        }

        Ok(builder.build()?)
    }

    fn api_config(&self) -> ApiConfig {
        ApiConfig::builder()
            .max_request_body_bytes(self.max_request_body_bytes)
            .max_decompressed_body_bytes(self.max_decompressed_body_bytes)
            .build()
    }

    fn query_config(&self) -> Result<QueryConfig, Box<dyn std::error::Error>> {
        let query_lookback_ms =
            u64::try_from(self.query_lookback.as_millis()).expect("checked by parse_whole_millis");

        let mut query_config_builder = QueryConfig::builder()
            .max_queued_queries(self.max_queued_queries)
            .query_queue_timeout(self.query_queue_timeout.into_option())
            .query_timeout(self.query_timeout.into_option())
            .max_query_samples(self.max_query_samples)
            .max_query_points(self.max_query_points)
            .query_lookback_ms(query_lookback_ms);

        if let Some(query_threads) = self.query_threads {
            query_config_builder = query_config_builder.query_threads(query_threads);
        }

        Ok(query_config_builder.build()?)
    }

    fn server_config(&self) -> Result<ServerConfig, Box<dyn std::error::Error>> {
        Ok(ServerConfig::builder(&self.listen)
            .api_config(self.api_config())
            .query_config(self.query_config()?)
            .engine_metrics_interval(self.engine_metrics_interval.into_option())
            .build()?)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let server_runtime = ServerRuntime::start(args.db_config()?, args.server_config()?).await?;
    server_runtime.run_until_shutdown(shutdown_signal()).await?;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct OptionalDuration(Option<Duration>);

impl OptionalDuration {
    fn into_option(self) -> Option<Duration> {
        self.0
    }
}

impl std::fmt::Display for OptionalDuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(duration) => write!(f, "{}", humantime::format_duration(duration)),
            None => f.write_str("none"),
        }
    }
}

impl std::str::FromStr for OptionalDuration {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.eq_ignore_ascii_case("none") {
            return Ok(Self(None));
        }

        let duration: humantime::Duration = text.parse().map_err(|e| format!("{e}"))?;
        if duration.is_zero() {
            return Err("must be greater than zero or \"none\"".into());
        }

        Ok(Self(Some(duration.into())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_requires_positive_whole_milliseconds() {
        assert!(Args::try_parse_from(["tsdb"]).unwrap().retention.is_none());
        for value in ["7d", "1ms"] {
            let args = Args::try_parse_from(["tsdb", "--retention", value]).unwrap();
            assert!(args.db_config().is_ok());
        }
        for value in ["0", "1.5ms"] {
            if let Ok(args) = Args::try_parse_from(["tsdb", "--retention", value]) {
                assert!(args.db_config().is_err());
            }
        }
        for duration in [Duration::ZERO, Duration::from_micros(1500), Duration::MAX] {
            assert!(DbConfig::builder(".").retention(duration).build().is_err());
        }
    }
}
