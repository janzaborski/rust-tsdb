mod buffer;
pub mod codec;
pub mod error;
mod flusher;
mod lsn;
pub mod reader;
pub mod record;
pub mod replay;
pub mod segment;
mod writer;

pub use codec::LabelSetEncoding;
pub use error::{CodecError, Corruption, WalError};
pub use lsn::{Durability, Lsn};
pub use reader::RecoveryReport;
pub use record::{RecordKind, SamplesEntry, SeriesEntry, WalRecord};
pub use replay::{ReplaySink, ResolveStats};
pub use writer::WalWriter;

use buffer::WalBuffer;
use flusher::{Cut, Threads};
use lsn::Progress;
use segment::ActiveSegment;
use std::fs::{self, File};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::metrics::{EngineMetrics, Metric};

pub const DEFAULT_SEGMENT_MAX_BYTES: NonZeroU64 = NonZeroU64::new(128 << 20).unwrap();
pub const DEFAULT_FLUSH_THRESHOLD: NonZeroUsize = NonZeroUsize::new(4 << 20).unwrap();
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_millis(100);
pub const DEFAULT_BUFFER_CAPACITY: NonZeroUsize = NonZeroUsize::new(8 << 20).unwrap();
pub const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_secs(1);
pub const DEFAULT_USE_WRITEBACK: bool = true;
pub const DEFAULT_GROUP_COMMIT_BYTES: NonZeroUsize = NonZeroUsize::new(256 << 10).unwrap();
pub const DEFAULT_GROUP_COMMIT_DELAY: Duration = Duration::from_micros(200);
pub const DEFAULT_GROUP_COMMIT: Option<GroupCommit> = Some(GroupCommit {
    delay: DEFAULT_GROUP_COMMIT_DELAY,
    bytes: DEFAULT_GROUP_COMMIT_BYTES,
});

#[derive(Clone, Copy, Debug)]
pub struct GroupCommit {
    pub(crate) delay: Duration,
    pub(crate) bytes: NonZeroUsize,
}

impl GroupCommit {
    pub fn new(delay: Duration, bytes: NonZeroUsize) -> Self {
        Self { delay, bytes }
    }
}

#[derive(Clone, Debug)]
pub struct WalConfig {
    pub(crate) dir: PathBuf,
    pub(crate) segment_max_bytes: NonZeroU64,
    pub(crate) flush_interval: Duration,
    pub(crate) flush_threshold: NonZeroUsize,
    pub(crate) buffer_capacity: NonZeroUsize,
    pub(crate) sync_interval: Duration,
    pub(crate) use_writeback: bool,
    pub(crate) group_commit: Option<GroupCommit>,
}

#[must_use]
pub struct WalConfigBuilder(WalConfig);

impl WalConfig {
    pub fn builder(dir: impl Into<PathBuf>) -> WalConfigBuilder {
        WalConfigBuilder(Self {
            dir: dir.into(),
            segment_max_bytes: DEFAULT_SEGMENT_MAX_BYTES,
            flush_interval: DEFAULT_FLUSH_INTERVAL,
            flush_threshold: DEFAULT_FLUSH_THRESHOLD,
            buffer_capacity: DEFAULT_BUFFER_CAPACITY,
            sync_interval: DEFAULT_SYNC_INTERVAL,
            use_writeback: DEFAULT_USE_WRITEBACK,
            group_commit: DEFAULT_GROUP_COMMIT,
        })
    }

    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self::builder(dir).0
    }
}

impl WalConfigBuilder {
    pub fn segment_max_bytes(mut self, v: NonZeroU64) -> Self {
        self.0.segment_max_bytes = v;
        self
    }

    pub fn flush_interval(mut self, v: Duration) -> Self {
        self.0.flush_interval = v;
        self
    }

    pub fn flush_threshold(mut self, v: NonZeroUsize) -> Self {
        self.0.flush_threshold = v;
        self
    }

    pub fn buffer_capacity(mut self, v: NonZeroUsize) -> Self {
        self.0.buffer_capacity = v;
        self
    }

    pub fn sync_interval(mut self, v: Duration) -> Self {
        self.0.sync_interval = v;
        self
    }

    pub fn use_writeback(mut self, v: bool) -> Self {
        self.0.use_writeback = v;
        self
    }

    pub fn group_commit_delay(mut self, v: Duration) -> Self {
        if let Some(gc) = &mut self.0.group_commit {
            gc.delay = v;
        } else {
            self.0.group_commit = Some(GroupCommit {
                delay: v,
                bytes: DEFAULT_GROUP_COMMIT_BYTES,
            });
        }

        self
    }

    pub fn group_commit_bytes(mut self, v: NonZeroUsize) -> Self {
        if let Some(gc) = &mut self.0.group_commit {
            gc.bytes = v;
        } else {
            self.0.group_commit = Some(GroupCommit {
                delay: DEFAULT_GROUP_COMMIT_DELAY,
                bytes: v,
            });
        }

        self
    }

    pub fn group_commit(mut self, v: Option<GroupCommit>) -> Self {
        self.0.group_commit = v;
        self
    }

    fn nonzero(field: &'static str, dur: Duration) -> Result<(), WalError> {
        if dur.is_zero() {
            Err(WalError::Config(format!("{field} must be nonzero")))
        } else {
            Ok(())
        }
    }

    pub fn build(self) -> Result<WalConfig, WalError> {
        Self::nonzero("flush_interval", self.0.flush_interval)?;
        Self::nonzero("sync_interval", self.0.sync_interval)?;
        if let Some(gc) = self.0.group_commit {
            Self::nonzero("group_commit_delay", gc.delay)?;
        }

        Ok(self.0)
    }
}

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
    threads: Threads,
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
        let segment =
            ActiveSegment::create(&config.dir, recovery.last_segment.map_or(1, |id| id + 1))?;

        let shared = Arc::new(Shared {
            buffer: WalBuffer::new(config.buffer_capacity.get(), config.flush_threshold.get()),
            progress: Progress::default(),
            sync_file: Mutex::new(segment.file()),
            active_segment: AtomicU64::new(segment.info.id),
            cut: Cut::default(),
            metrics,
        });

        let threads = Threads::spawn(&shared, segment, &config)?;

        Ok(Self {
            shared,
            config_dir: config.dir,
            threads,
            recovery,
        })
    }

    pub fn writer(&self) -> WalWriter {
        WalWriter::new(Arc::clone(&self.shared))
    }

    pub fn mark_cut(&self) -> Result<CutTicket, WalError> {
        let lsn = self.shared.buffer.mark_cut()?;
        self.shared.progress.unpark_flusher();

        Ok(CutTicket(lsn))
    }

    pub fn wait_cut(&self, _ticket: CutTicket) -> u64 {
        self.shared.cut.wait()
    }

    pub fn cut(&self) -> Result<u64, WalError> {
        Ok(self.wait_cut(self.mark_cut()?))
    }

    pub fn remove_through(&self, id: u64) -> Result<usize, WalError> {
        let id = id.min(self.shared.active_segment.load(Relaxed).saturating_sub(1));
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
        Ok(self.threads.join()?)
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        self.shared.buffer.close();
        let _ = self.threads.join();
    }
}

impl CutTicket {
    pub fn lsn(&self) -> Lsn {
        self.0
    }
}

#[cfg(test)]
mod tests;
