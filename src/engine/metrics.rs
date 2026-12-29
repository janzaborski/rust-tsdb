use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::engine::db::DbShared;
use crate::model::Sample;

macro_rules! metrics {
    ($($variant:ident, $name:literal, $kind:literal, $help:literal;)*) => {
        #[derive(Clone, Copy)]
        pub(crate) enum Metric { $($variant,)* }
        pub(crate) const METRICS: &[Metric] = &[$(Metric::$variant,)*];
        impl Metric {
            pub(crate) fn descriptor(self) -> (&'static str, &'static str, &'static str) {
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
    MaxBuffer, "max_buffer_samples", "gauge", "Active sample count above which writes are refused.";
    Occupancy, "buffer_occupancy_ratio", "gauge", "Active RAM samples (including those being flushed) divided by the configured maximum buffer size.";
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
    RetentionDeletedSegments, "retention_deleted_segments_total", "counter", "Data segments deleted by retention.";
    RetentionDeletedBytes, "retention_deleted_bytes_total", "counter", "Bytes of data segments deleted by retention.";
    RetentionErrors, "retention_errors_total", "counter", "Failed retention file deletions and directory syncs.";
    Flushes, "flushes_total", "counter", "Completed data flush attempts.";
    FlushErrors, "flush_errors_total", "counter", "Failed data flush attempts.";
    FlushTime, "flush_duration_seconds_total", "counter", "Cumulative data flush duration, including WAL prune and cleanup.";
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

    pub(crate) fn subtract(&self, metric: Metric, value: u64) {
        self.values[metric as usize].fetch_sub(value, Relaxed);
    }

    pub(crate) fn set(&self, metric: Metric, value: u64) {
        self.values[metric as usize].store(value, Relaxed);
    }

    pub(crate) fn time(&self, metric: Metric, elapsed: Duration) {
        self.add(metric, elapsed.as_nanos() as u64);
    }
}

pub(crate) type Snapshot = [Option<f64>; METRICS.len()];

impl DbShared {
    pub(crate) fn metric_snapshot(&self) -> Snapshot {
        let metrics = &self.metrics;

        let mut snapshot = metrics
            .values
            .each_ref()
            .map(|value| Some(value.load(Relaxed) as f64));

        let (series, names) = self.metric_index_counts();
        snapshot[Series as usize] = Some(series as f64);
        snapshot[Names as usize] = Some(names as f64);

        let (buffered, flushing, threshold, max_buffer) = self.metric_buffer_counts();
        snapshot[Buffered as usize] = Some(buffered as f64);
        snapshot[Flushing as usize] = Some(flushing as f64);
        snapshot[Threshold as usize] = Some(threshold as f64);
        snapshot[MaxBuffer as usize] = Some(max_buffer as f64);
        snapshot[Occupancy as usize] = Some((buffered + flushing) as f64 / max_buffer as f64);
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
}

pub(crate) fn unix_millis() -> u64 {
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
