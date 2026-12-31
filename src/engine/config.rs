use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use crate::engine::DbError;
use crate::engine::disk::segment::SegmentStoreConfig;
use crate::engine::disk::wal::{Durability, WalConfig};

pub const DEFAULT_BUFFER_FLUSH_THRESHOLD_SAMPLES: NonZeroUsize =
    NonZeroUsize::new(100_000).unwrap();
pub const DEFAULT_DURABILITY: Durability = Durability::None;
pub const DEFAULT_SEGMENT_FLUSH_INTERVAL: Option<Duration> = Some(Duration::from_secs(2 * 60 * 60));
pub const DEFAULT_RETENTION_INTERVAL: Duration = Duration::from_secs(5 * 60);
pub const DEFAULT_MAX_BUFFER_SAMPLES: NonZeroUsize = NonZeroUsize::new(400_000).unwrap();

#[derive(Clone, Debug)]
pub struct DbConfig {
    pub(crate) segment_store_config: SegmentStoreConfig,
    pub(crate) wal_config: WalConfig,
    pub(crate) buffer_flush_threshold_samples: NonZeroUsize,
    pub(crate) durability: Durability,
    pub(crate) segment_flush_interval: Option<Duration>,
    pub(crate) retention: Option<Duration>,
    pub(crate) retention_interval: Duration,
    pub(crate) max_buffer_samples: NonZeroUsize,
}

#[must_use]
pub struct DbConfigBuilder {
    db_config: DbConfig,
}

impl DbConfig {
    /// The WAL defaults to `<data_dir>/wal` and segments default to `<data_dir>`
    /// with default settings.
    pub fn builder(data_dir: impl Into<PathBuf>) -> DbConfigBuilder {
        let data_dir = data_dir.into();
        DbConfigBuilder {
            db_config: Self {
                wal_config: WalConfig::new(data_dir.join("wal")),
                segment_store_config: SegmentStoreConfig::new(data_dir),
                buffer_flush_threshold_samples: DEFAULT_BUFFER_FLUSH_THRESHOLD_SAMPLES,
                durability: DEFAULT_DURABILITY,
                segment_flush_interval: DEFAULT_SEGMENT_FLUSH_INTERVAL,
                retention: None,
                retention_interval: DEFAULT_RETENTION_INTERVAL,
                max_buffer_samples: DEFAULT_MAX_BUFFER_SAMPLES,
            },
        }
    }

    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self::builder(data_dir).db_config
    }
}

impl DbConfigBuilder {
    pub fn segment_store_config(mut self, segment_store_config: SegmentStoreConfig) -> Self {
        self.db_config.segment_store_config = segment_store_config;
        self
    }

    pub fn wal_config(mut self, wal_config: WalConfig) -> Self {
        self.db_config.wal_config = wal_config;
        self
    }

    pub fn buffer_flush_threshold_samples(
        mut self,
        buffer_flush_threshold_samples: NonZeroUsize,
    ) -> Self {
        self.db_config.buffer_flush_threshold_samples = buffer_flush_threshold_samples;
        self
    }

    pub fn durability(mut self, durability: Durability) -> Self {
        self.db_config.durability = durability;
        self
    }

    pub fn segment_flush_interval(mut self, segment_flush_interval: Option<Duration>) -> Self {
        self.db_config.segment_flush_interval = segment_flush_interval;
        self
    }

    /// Hide samples older than this duration and delete fully expired segments.
    /// Defaults to keeping all samples.
    pub fn retention(mut self, retention: Duration) -> Self {
        self.db_config.retention = Some(retention);
        self
    }

    pub fn retention_interval(mut self, retention_interval: Duration) -> Self {
        self.db_config.retention_interval = retention_interval;
        self
    }

    pub fn max_buffer_samples(mut self, max_buffer_samples: NonZeroUsize) -> Self {
        self.db_config.max_buffer_samples = max_buffer_samples;
        self
    }

    pub fn build(self) -> Result<DbConfig, DbError> {
        let DbConfig {
            buffer_flush_threshold_samples,
            max_buffer_samples,
            segment_flush_interval,
            retention,
            retention_interval,
            ..
        } = self.db_config;

        if let Some(duration) = retention
            && (duration.is_zero()
                || !duration.subsec_nanos().is_multiple_of(1_000_000)
                || u64::try_from(duration.as_millis()).is_err())
        {
            return Err(DbError::Config(
                "retention must be a positive whole number of milliseconds fitting in u64".into(),
            ));
        }

        if segment_flush_interval.is_some_and(|d| d.is_zero()) {
            return Err(DbError::Config(
                "segment_flush_interval must be nonzero".into(),
            ));
        }

        if retention_interval.is_zero() {
            return Err(DbError::Config("retention_interval must be nonzero".into()));
        }

        if max_buffer_samples < buffer_flush_threshold_samples {
            return Err(DbError::Config(format!(
                "max_buffer_samples ({max_buffer_samples}) must not be below buffer_flush_threshold_samples ({buffer_flush_threshold_samples})"
            )));
        }

        Ok(self.db_config)
    }
}
