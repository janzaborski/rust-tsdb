use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::{
    Db, WriteBatch,
    model::{LabelSet, Sample},
};

pub const DEFAULT_ENGINE_METRICS_INTERVAL: Duration = Duration::from_secs(10);

macro_rules! metrics {
    ($($variant:ident, $name:literal, $kind:literal, $help:literal;)*) => {
        #[derive(Clone, Copy)]
        pub(crate) enum Metric { $($variant,)* }
        const METRICS: &[Metric] = &[$(Metric::$variant,)*];
        impl Metric {
            fn descriptor(self) -> (&'static str, &'static str, &'static str) {
                match self {
                    $(Self::$variant => (concat!("tsdb_engine_", $name), $kind, $help),)*
                }
            }
        }
    };
}

metrics! {
    Offered, "samples_offered_total", "counter", "Samples offered to the engine by all writers.";
    Accepted, "samples_accepted_total", "counter", "Samples appended to RAM, including sampler writes.";
    Duplicate, "samples_duplicate_total", "counter", "Samples discarded for matching the newest timestamp in their series.";
    OutOfOrder, "samples_out_of_order_total", "counter", "Samples discarded for being older than the newest sample in their series.";
    ClientSamples, "http_samples_submitted_total", "counter", "Samples submitted in decoded HTTP write batches.";
    Writes, "write_batches_total", "counter", "Completed engine write calls.";
    WriteErrors, "write_errors_total", "counter", "Failed engine write calls.";
    WriteTime, "write_duration_seconds_total", "counter", "Cumulative engine write duration.";
    Waits, "durability_waits_total", "counter", "Completed durability wait calls.";
    WaitTime, "durability_wait_duration_seconds_total", "counter", "Cumulative durability wait duration.";
    Buffered, "buffered_samples", "gauge", "Samples in active RAM buffers.";
    Flushing, "flushing_samples", "gauge", "Detached samples being written to a data segment.";
    Threshold, "buffer_flush_threshold_samples", "gauge", "Sample count that triggers a flush for persistent storage.";
    Occupancy, "buffer_occupancy_ratio", "gauge", "Active RAM samples divided by the configured flush threshold.";
    BufferBytes, "buffered_sample_payload_bytes", "gauge", "Active sample count times the in-memory sample size.";
    Series, "indexed_series", "gauge", "Series registered in the index.";
    Names, "indexed_metric_names", "gauge", "Distinct metric names registered in the index.";
    Queries, "queries_total", "counter", "Completed storage queries, including engine metric queries.";
    QueryErrors, "query_errors_total", "counter", "Failed storage queries.";
    QueryTime, "query_duration_seconds_total", "counter", "Cumulative storage query duration.";
    Matched, "query_matched_series_total", "counter", "Series matched across storage queries.";
    Returned, "query_returned_samples_total", "counter", "Samples returned by storage queries before expression evaluation.";
    SegmentReads, "segment_reads_total", "counter", "Data segment reads by storage queries.";
    SegmentReadBytes, "segment_read_bytes_total", "counter", "Bytes read from data segments by storage queries.";
    Segments, "segments", "gauge", "Number of committed data segments.";
    SegmentBytes, "segment_bytes", "gauge", "Size of committed data segments.";
    Flushes, "flushes_total", "counter", "Completed data flush attempts.";
    FlushErrors, "flush_errors_total", "counter", "Failed data flush attempts.";
    FlushTime, "flush_duration_seconds_total", "counter", "Cumulative data flush duration, including WAL cut and cleanup.";
    Flushed, "flushed_samples_total", "counter", "Samples committed to data segments.";
    SegmentWrittenBytes, "segment_written_bytes_total", "counter", "Bytes committed to data segments since startup.";
    WalQueue, "wal_queue_bytes", "gauge", "Bytes queued in the WAL buffer.";
    WalBacklog, "wal_backlog_bytes", "gauge", "WAL bytes appended but not yet written, including in-flight bytes.";
    WalAppended, "wal_appended_bytes_total", "counter", "WAL bytes appended since startup.";
    WalWritten, "wal_written_bytes_total", "counter", "WAL bytes written since startup.";
    WalWaiters, "wal_durability_waiters", "gauge", "Current WAL durability waiters.";
    WalActiveBytes, "wal_active_segment_bytes", "gauge", "Bytes written to the active WAL file.";
    WalRotations, "wal_rotations_total", "counter", "WAL segment rotations.";
    WalSyncs, "wal_syncs_total", "counter", "Completed WAL file syncs.";
    WalSyncTime, "wal_sync_duration_seconds_total", "counter", "Cumulative WAL file sync duration.";
    WalRemoved, "wal_segments_removed_total", "counter", "WAL files removed.";
    ReplayTime, "wal_replay_duration_seconds", "gauge", "Time spent replaying the WAL at startup.";
    ReplaySegments, "wal_replayed_segments", "gauge", "WAL segments processed during startup.";
    ReplayRecords, "wal_replayed_records", "gauge", "WAL records replayed at startup.";
    ReplaySamples, "wal_recovered_samples", "gauge", "Samples accepted during WAL recovery.";
    ReplayTruncated, "wal_truncated_bytes", "gauge", "Bytes removed from an incomplete WAL tail during recovery.";
    ReplayUnknown, "wal_unresolved_series", "gauge", "Unresolved WAL series at the end of recovery.";
    ReplayDropped, "wal_discarded_samples", "gauge", "WAL samples dropped for unresolved series.";
    Ready, "ready", "gauge", "Whether the database is ready to serve queries.";
    Started, "start_time_seconds", "gauge", "Unix timestamp at engine startup.";
    Uptime, "uptime_seconds", "gauge", "Time since engine startup.";
    Rss, "process_resident_memory_bytes", "gauge", "Current resident memory of the TSDB process.";
    PeakRss, "process_peak_resident_memory_bytes", "gauge", "Peak resident memory of the TSDB process.";
    Threads, "process_threads", "gauge", "Threads in the TSDB process.";
    Cpu, "process_cpu_seconds_total", "counter", "User and system CPU time of the TSDB process.";
}

use Metric::*;

pub(crate) struct EngineMetrics {
    values: [AtomicU64; METRICS.len()],
    started: Instant,
    start_ms: u64,
}

impl Default for EngineMetrics {
    fn default() -> Self {
        Self {
            values: std::array::from_fn(|_| AtomicU64::new(0)),
            started: Instant::now(),
            start_ms: unix_millis(),
        }
    }
}

impl EngineMetrics {
    pub(crate) fn add(&self, metric: Metric, value: u64) {
        self.values[metric as usize].fetch_add(value, Relaxed);
    }

    pub(crate) fn set(&self, metric: Metric, value: u64) {
        self.values[metric as usize].store(value, Relaxed);
    }

    pub(crate) fn time(&self, metric: Metric, elapsed: Duration) {
        self.add(metric, elapsed.as_nanos() as u64);
    }
}

pub(crate) type Snapshot = [Option<f64>; METRICS.len()];

impl Db {
    fn metric_snapshot(&self) -> Snapshot {
        let metrics = &self.metrics;
        let mut snapshot = metrics
            .values
            .each_ref()
            .map(|value| Some(value.load(Relaxed) as f64));
        let (series, names) = self.metric_index_counts();
        snapshot[Series as usize] = Some(series as f64);
        snapshot[Names as usize] = Some(names as f64);
        let (buffered, flushing, threshold) = self.metric_buffer_counts();
        snapshot[Buffered as usize] = Some(buffered as f64);
        snapshot[Flushing as usize] = Some(flushing as f64);
        snapshot[Threshold as usize] = Some(threshold as f64);
        snapshot[Occupancy as usize] = Some(buffered as f64 / threshold as f64);
        snapshot[BufferBytes as usize] = Some(buffered as f64 * size_of::<Sample>() as f64);
        let (queued, appended, written, waiters) = self.metric_wal_progress();
        snapshot[WalQueue as usize] = Some(queued as f64);
        snapshot[WalBacklog as usize] = Some(appended.saturating_sub(written) as f64);
        snapshot[WalAppended as usize] = Some(appended as f64);
        snapshot[WalWritten as usize] = Some(written as f64);
        snapshot[WalWaiters as usize] = Some(waiters as f64);

        for metric in [
            WriteTime,
            WaitTime,
            QueryTime,
            FlushTime,
            WalSyncTime,
            ReplayTime,
        ] {
            snapshot[metric as usize] = snapshot[metric as usize].map(|ns| ns / 1e9);
        }
        snapshot[Ready as usize] = Some(u8::from(self.is_running()).into());
        snapshot[Started as usize] = Some(metrics.start_ms as f64 / 1000.0);
        snapshot[Uptime as usize] = Some(metrics.started.elapsed().as_secs_f64());
        process_snapshot(&mut snapshot);
        snapshot
    }

    pub(crate) fn render_engine_metrics(&self) -> String {
        let mut output = String::new();
        let snapshot = self.metric_snapshot();
        for &metric in METRICS {
            if let Some(value) = snapshot[metric as usize] {
                let (name, kind, help) = metric.descriptor();
                writeln!(
                    output,
                    "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
                )
                .expect("writing to String cannot fail");
            }
        }
        output
    }
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn process_snapshot(snapshot: &mut Snapshot) {
    for metric in [Rss, PeakRss, Threads, Cpu] {
        snapshot[metric as usize] = None;
    }
    #[cfg(target_os = "linux")]
    {
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            for (key, metric, scale) in [
                ("VmRSS:", Rss, 1024.0),
                ("VmHWM:", PeakRss, 1024.0),
                ("Threads:", Threads, 1.0),
            ] {
                snapshot[metric as usize] = status
                    .lines()
                    .find_map(|line| line.strip_prefix(key))
                    .and_then(|value| value.split_whitespace().next())
                    .and_then(|value| value.parse::<f64>().ok())
                    .map(|value| value * scale);
            }
        }
        let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
        // getrusage initializes the output on success.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } == 0 {
            let usage = unsafe { usage.assume_init() };
            let seconds = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 / 1e6;
            snapshot[Cpu as usize] = Some(seconds(usage.ru_utime) + seconds(usage.ru_stime));
        }
    }
}

const RATES: &[(&str, Metric)] = &[
    ("samples_offered_per_second", Offered),
    ("samples_accepted_per_second", Accepted),
    ("samples_duplicate_per_second", Duplicate),
    ("samples_out_of_order_per_second", OutOfOrder),
    ("http_samples_submitted_per_second", ClientSamples),
    ("write_batches_per_second", Writes),
    ("write_errors_per_second", WriteErrors),
    ("queries_per_second", Queries),
    ("query_errors_per_second", QueryErrors),
    ("segment_written_bytes_per_second", SegmentWrittenBytes),
    ("wal_appended_bytes_per_second", WalAppended),
    ("wal_written_bytes_per_second", WalWritten),
    ("process_cpu_cores", Cpu),
];

const MEANS: &[(&str, Metric, Metric)] = &[
    ("write_mean_seconds", WriteTime, Writes),
    ("durability_wait_mean_seconds", WaitTime, Waits),
    ("query_mean_seconds", QueryTime, Queries),
    ("flush_mean_seconds", FlushTime, Flushes),
];

#[derive(Default)]
struct Sampler {
    previous: Option<(Instant, Snapshot)>,
    last_timestamp: Option<u64>,
}

impl Sampler {
    fn batch(&mut self, timestamp: u64, now: Instant, snapshot: Snapshot) -> Option<WriteBatch> {
        if self.last_timestamp.is_some_and(|last| timestamp <= last) {
            return None;
        }
        let mut batch = WriteBatch { series: Vec::new() };
        let mut push = |name: &str, value| {
            batch.series.push((
                LabelSet::from_pairs([("__name__", name)]),
                vec![Sample::new(timestamp, value)],
            ));
        };
        for &metric in METRICS {
            if let Some(value) = snapshot[metric as usize] {
                push(metric.descriptor().0, value);
            }
        }
        if let Some((then, previous)) = self.previous {
            let elapsed = now.duration_since(then).as_secs_f64();
            if elapsed > 0.0 {
                let delta = |metric: Metric| {
                    Some((snapshot[metric as usize]? - previous[metric as usize]?).max(0.0))
                };
                for &(name, metric) in RATES {
                    if let Some(value) = delta(metric) {
                        push(&format!("tsdb_engine_{name}"), value / elapsed);
                    }
                }
                for &(name, total, count) in MEANS {
                    if let (Some(total), Some(count)) = (delta(total), delta(count)) {
                        push(
                            &format!("tsdb_engine_{name}"),
                            if count > 0.0 { total / count } else { f64::NAN },
                        );
                    }
                }
            }
        }
        self.previous = Some((now, snapshot));
        self.last_timestamp = Some(timestamp);
        Some(batch)
    }
}

/// Periodically write engine measurements as ordinary time series until shutdown.
pub async fn run_engine_metrics(
    db: Arc<Db>,
    interval: Duration,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) {
    if interval.is_zero() {
        return;
    }
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sampler = Sampler::default();
    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            _ = ticks.tick() => {}
        }
        let worker_db = Arc::clone(&db);
        let result = tokio::task::spawn_blocking(move || {
            let write = if worker_db.is_running() {
                let snapshot = worker_db.metric_snapshot();
                sampler
                    .batch(unix_millis(), Instant::now(), snapshot)
                    .map(|batch| worker_db.write(batch))
            } else {
                None
            };
            (sampler, write)
        })
        .await;
        match result {
            Ok((next, write)) => {
                sampler = next;
                match write {
                    Some(Ok(lsn)) => db.wait(lsn).await,
                    Some(Err(error)) => tracing::warn!(%error, "engine metrics write failed"),
                    None => {}
                }
            }
            Err(error) => {
                tracing::error!(%error, "engine metrics sampler stopped");
                break;
            }
        }
    }
}
