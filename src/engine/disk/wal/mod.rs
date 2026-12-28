pub mod config;
pub mod error;
pub mod format;
mod replay;
mod write;

#[cfg(test)]
mod tests;

use std::fs;
use std::io;
use std::sync::Arc;
use std::time::Instant;

use crate::engine::metrics::{EngineMetrics, Metric};
use format::segment::ActiveWalSegment;
use replay::reader;
use write::{WalWorkers, buffer::WalBuffer, durability::Progress};

pub use config::{
    DEFAULT_WAL_BUFFER_CAPACITY, DEFAULT_WAL_FLUSH_INTERVAL, DEFAULT_WAL_FLUSH_THRESHOLD,
    DEFAULT_WAL_GROUP_COMMIT_BYTES, DEFAULT_WAL_GROUP_COMMIT_DELAY, DEFAULT_WAL_SEGMENT_MAX_BYTES,
    DEFAULT_WAL_SYNC_INTERVAL, DEFAULT_WAL_USE_WRITEBACK, GroupCommit, WalConfig, WalConfigBuilder,
};
pub use error::{AppendError, CheckpointError, CodecError, Corruption, WalError};
pub use format::segment::WalSegmentId;
pub use replay::reader::{RecoveryReport, TruncatedTail};
pub use replay::resolver::{ReplaySink, ResolveStats};
pub use write::buffer_writer::WalWriter;
pub use write::durability::{Durability, Lsn};

pub(crate) struct Shared {
    pub(crate) buffer: WalBuffer,
    pub(crate) progress: Progress,
    pub(crate) metrics: Arc<EngineMetrics>,
    pub(crate) start_lsn: Lsn,
}

pub struct Wal {
    shared: Arc<Shared>,
    workers: WalWorkers,
    recovery: RecoveryReport,
}

impl Wal {
    pub fn open(config: WalConfig, sink: &mut impl ReplaySink) -> Result<Self, WalError> {
        Self::open_with_metrics(config, Arc::new(EngineMetrics::default()), sink)
    }

    pub(crate) fn open_with_metrics(
        config: WalConfig,
        metrics: Arc<EngineMetrics>,
        sink: &mut impl ReplaySink,
    ) -> Result<Self, WalError> {
        let replay_started = Instant::now();
        let (recovery, closed_wal_segments) = reader::replay(&config.dir, sink)?;

        metrics.time(Metric::ReplayTime, replay_started.elapsed());
        metrics.set(Metric::ReplaySegments, recovery.segments as u64);
        metrics.set(Metric::ReplayRecords, recovery.records);
        metrics.set(
            Metric::ReplayTruncated,
            recovery.truncated.map_or(0, |tail| tail.dropped_bytes),
        );
        metrics.set(Metric::ReplayUnknown, recovery.series.unknown_series);
        metrics.set(Metric::ReplayDropped, recovery.series.dropped_samples);

        fs::create_dir_all(&config.dir)?;

        let start_lsn = recovery.end_lsn;
        let next_segment_id = recovery
            .last_segment_id
            .map_or(WalSegmentId::FIRST, WalSegmentId::next);
        let active_wal_segment = ActiveWalSegment::create(&config.dir, next_segment_id, start_lsn)?;

        let shared = Arc::new(Shared {
            buffer: WalBuffer::new(
                config.buffer_capacity.get(),
                config.flush_threshold.get(),
                start_lsn,
                config.group_commit.map(|gc| gc.bytes.get()),
            ),
            progress: Progress::new(start_lsn),
            metrics,
            start_lsn,
        });

        let workers = WalWorkers::spawn(
            Arc::clone(&shared),
            active_wal_segment,
            closed_wal_segments,
            recovery.checkpoint_lsn,
            &config,
        )?;

        Ok(Self {
            shared,
            workers,
            recovery,
        })
    }

    pub fn writer(&self) -> WalWriter {
        WalWriter::new(Arc::clone(&self.shared))
    }

    pub fn recovery(&self) -> &RecoveryReport {
        &self.recovery
    }

    pub fn current_lsn(&self) -> Lsn {
        self.shared.buffer.end_lsn()
    }

    pub fn prune_through(&self, lsn: Lsn) {
        self.shared.buffer.request_prune(lsn);
    }

    pub fn close(mut self) -> io::Result<()> {
        self.shared.buffer.close();
        self.workers.join()
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        self.shared.buffer.close();
        if let Err(error) = self.workers.join() {
            tracing::error!(%error, "wal shutdown failed in drop");
        }
    }
}
