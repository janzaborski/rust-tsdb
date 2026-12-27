use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::time::Duration;

use super::error::WalError;

pub const DEFAULT_WAL_SEGMENT_MAX_BYTES: NonZeroU64 = NonZeroU64::new(128 << 20).unwrap();
pub const DEFAULT_WAL_FLUSH_THRESHOLD: NonZeroUsize = NonZeroUsize::new(4 << 20).unwrap();
pub const DEFAULT_WAL_FLUSH_INTERVAL: Duration = Duration::from_millis(100);
pub const DEFAULT_WAL_BUFFER_CAPACITY: NonZeroUsize = NonZeroUsize::new(8 << 20).unwrap();
pub const DEFAULT_WAL_SYNC_INTERVAL: Duration = Duration::from_secs(1);
pub const DEFAULT_WAL_USE_WRITEBACK: bool = true;
pub const DEFAULT_WAL_GROUP_COMMIT_BYTES: NonZeroUsize = NonZeroUsize::new(256 << 10).unwrap();
pub const DEFAULT_WAL_GROUP_COMMIT_DELAY: Duration = Duration::from_micros(200);
pub const DEFAULT_WAL_GROUP_COMMIT: Option<GroupCommit> = Some(GroupCommit {
    delay: DEFAULT_WAL_GROUP_COMMIT_DELAY,
    bytes: DEFAULT_WAL_GROUP_COMMIT_BYTES,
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
            segment_max_bytes: DEFAULT_WAL_SEGMENT_MAX_BYTES,
            flush_interval: DEFAULT_WAL_FLUSH_INTERVAL,
            flush_threshold: DEFAULT_WAL_FLUSH_THRESHOLD,
            buffer_capacity: DEFAULT_WAL_BUFFER_CAPACITY,
            sync_interval: DEFAULT_WAL_SYNC_INTERVAL,
            use_writeback: DEFAULT_WAL_USE_WRITEBACK,
            group_commit: DEFAULT_WAL_GROUP_COMMIT,
        })
    }

    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self::builder(dir).0
    }
}

impl WalConfigBuilder {
    pub fn segment_max_bytes(mut self, bytes: NonZeroU64) -> Self {
        self.0.segment_max_bytes = bytes;
        self
    }

    pub fn flush_interval(mut self, interval: Duration) -> Self {
        self.0.flush_interval = interval;
        self
    }

    pub fn flush_threshold(mut self, bytes: NonZeroUsize) -> Self {
        self.0.flush_threshold = bytes;
        self
    }

    pub fn buffer_capacity(mut self, bytes: NonZeroUsize) -> Self {
        self.0.buffer_capacity = bytes;
        self
    }

    pub fn sync_interval(mut self, interval: Duration) -> Self {
        self.0.sync_interval = interval;
        self
    }

    pub fn use_writeback(mut self, enabled: bool) -> Self {
        self.0.use_writeback = enabled;
        self
    }

    pub fn group_commit_delay(mut self, delay: Duration) -> Self {
        if let Some(gc) = &mut self.0.group_commit {
            gc.delay = delay;
        } else {
            self.0.group_commit = Some(GroupCommit {
                delay,
                bytes: DEFAULT_WAL_GROUP_COMMIT_BYTES,
            });
        }

        self
    }

    pub fn group_commit_bytes(mut self, bytes: NonZeroUsize) -> Self {
        if let Some(gc) = &mut self.0.group_commit {
            gc.bytes = bytes;
        } else {
            self.0.group_commit = Some(GroupCommit {
                delay: DEFAULT_WAL_GROUP_COMMIT_DELAY,
                bytes,
            });
        }

        self
    }

    pub fn group_commit(mut self, group_commit: Option<GroupCommit>) -> Self {
        self.0.group_commit = group_commit;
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
