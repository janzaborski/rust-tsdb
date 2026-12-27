mod config;
mod error;
pub mod format;
mod replay;
mod write;

#[cfg(test)]
mod tests;

pub use config::{
    DEFAULT_WAL_BUFFER_CAPACITY, DEFAULT_WAL_FLUSH_INTERVAL, DEFAULT_WAL_FLUSH_THRESHOLD,
    DEFAULT_WAL_GROUP_COMMIT, DEFAULT_WAL_GROUP_COMMIT_BYTES, DEFAULT_WAL_GROUP_COMMIT_DELAY,
    DEFAULT_WAL_SEGMENT_MAX_BYTES, DEFAULT_WAL_SYNC_INTERVAL, DEFAULT_WAL_USE_WRITEBACK,
    GroupCommit, WalConfig, WalConfigBuilder,
};
pub use error::{AppendError, CheckpointError, CodecError, Corruption, WalError};
pub use format::record::{RecordKind, SamplesEntry, SeriesEntry, WalRecord};
pub use format::segment::WalSegmentId;
pub use replay::reader::RecoveryReport;
pub use replay::resolver::{ReplaySink, ResolveStats};
pub use write::buffer_writer::WalWriter;
pub use write::durability::{Durability, Lsn};

use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::engine::metrics::{EngineMetrics, Metric};
use format::segment::{self, ActiveWalSegment};
use replay::reader;
use write::{WalWorkers, buffer::WalBuffer, durability::Progress, file_writer::Cut};

pub(crate) struct Shared {
    pub(crate) buffer: WalBuffer,
    pub(crate) progress: Progress,
    pub(crate) sync_file: Mutex<Arc<File>>,
    pub(crate) active_segment: AtomicU64,
    pub(crate) cut: Cut,
    pub(crate) metrics: Arc<EngineMetrics>,
}

pub struct Wal {
    shared: Arc<Shared>,
    config_dir: PathBuf,
    workers: WalWorkers,
    recovery: RecoveryReport,
}

pub struct CutTicket(Lsn);

impl Wal {
    pub(crate) fn open(
        config: WalConfig,
        sink: &mut impl ReplaySink,
        metrics: Arc<EngineMetrics>,
    ) -> Result<Self, WalError> {
        let dir_existed = config.dir.exists();
        fs::create_dir_all(&config.dir)?;

        if !dir_existed
            && let Some(parent) = config.dir.parent().filter(|p| !p.as_os_str().is_empty())
        {
            segment::sync_dir(parent)?;
        }

        let started = Instant::now();
        let recovery = reader::replay(&config.dir, sink)?;
        metrics.time(Metric::ReplayTime, started.elapsed());
        metrics.set(Metric::ReplaySegments, recovery.segments as u64);
        metrics.set(Metric::ReplayRecords, recovery.records);
        metrics.set(
            Metric::ReplayTruncated,
            recovery.truncated.map_or(0, |(_, _, dropped)| dropped),
        );
        metrics.set(Metric::ReplayUnknown, recovery.series.unknown_series);
        metrics.set(Metric::ReplayDropped, recovery.series.dropped_samples);
        let segment = ActiveWalSegment::create(
            &config.dir,
            recovery
                .last_segment_id
                .map_or(WalSegmentId::FIRST, |id| id.next()),
        )?;

        let shared = Arc::new(Shared {
            buffer: WalBuffer::new(config.buffer_capacity.get(), config.flush_threshold.get()),
            progress: Progress::default(),
            sync_file: Mutex::new(segment.file()),
            active_segment: AtomicU64::new(segment.info.id.0),
            cut: Cut::default(),
            metrics,
        });

        let workers = WalWorkers::spawn(&shared, segment, &config)?;

        Ok(Self {
            shared,
            config_dir: config.dir,
            workers,
            recovery,
        })
    }

    pub fn writer(&self) -> WalWriter {
        WalWriter::new(Arc::clone(&self.shared))
    }

    pub fn mark_cut(&self) -> CutTicket {
        let lsn = self.shared.buffer.mark_cut();
        self.shared.progress.unpark_flusher();

        CutTicket(lsn)
    }

    pub fn wait_cut(&self, _ticket: CutTicket) -> u64 {
        self.shared.cut.wait()
    }

    pub fn cut(&self) -> u64 {
        self.wait_cut(self.mark_cut())
    }

    pub fn remove_through(&self, id: WalSegmentId) -> Result<usize, WalError> {
        let id = id.min(WalSegmentId(
            self.shared.active_segment.load(Relaxed).saturating_sub(1),
        ));
        let mut removed = 0;

        for seg in segment::list(&self.config_dir)?
            .into_iter()
            .filter(|s| s.id <= id)
        {
            fs::remove_file(&seg.path)?;
            removed += 1;
            self.shared.metrics.add(Metric::WalRemoved, 1);
        }

        if removed > 0 {
            segment::sync_dir(&self.config_dir)?;
        }

        Ok(removed)
    }

    pub fn recovery(&self) -> &RecoveryReport {
        &self.recovery
    }

    pub fn close(mut self) -> Result<(), WalError> {
        self.shared.buffer.close();
        Ok(self.workers.join()?)
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        self.shared.buffer.close();
        let _ = self.workers.join();
    }
}

impl CutTicket {
    pub fn lsn(&self) -> Lsn {
        self.0
    }
}

//#[cfg(test)]
//mod tests;
