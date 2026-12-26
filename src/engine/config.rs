use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::time::Duration;

use crate::engine::DbError;
use crate::engine::disk::wal::{Durability, config::WalConfig};

pub const DEFAULT_BUFFER_FLUSH_THRESHOLD_SAMPLES: NonZeroUsize =
    NonZeroUsize::new(100_000).unwrap();
pub const DEFAULT_DURABILITY: Durability = Durability::None;
pub const DEFAULT_SEGMENT_FLUSH_INTERVAL: Duration = Duration::from_secs(2 * 60 * 60);
pub const DEFAULT_MAX_BUFFER_SAMPLES: NonZeroUsize = NonZeroUsize::new(400_000).unwrap();

#[derive(Clone, Debug)]
pub struct DbConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) wal_config: WalConfig,
    pub(crate) buffer_flush_threshold_samples: NonZeroUsize,
    pub(crate) durability: Durability,
    pub(crate) segment_flush_interval: Duration,
    pub(crate) max_buffer_samples: NonZeroUsize,
}

#[must_use]
pub struct DbConfigBuilder {
    db_config: DbConfig,
}

impl DbConfig {
    /// The WAL defaults to `<data_dir>/wal` with default settings.
    pub fn builder(data_dir: impl Into<PathBuf>) -> DbConfigBuilder {
        let data_dir = data_dir.into();
        DbConfigBuilder {
            db_config: Self {
                wal_config: WalConfig::new(data_dir.join("wal")),
                data_dir,
                buffer_flush_threshold_samples: DEFAULT_BUFFER_FLUSH_THRESHOLD_SAMPLES,
                durability: DEFAULT_DURABILITY,
                segment_flush_interval: DEFAULT_SEGMENT_FLUSH_INTERVAL,
                max_buffer_samples: DEFAULT_MAX_BUFFER_SAMPLES,
            },
        }
    }

    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self::builder(data_dir).db_config
    }
}

impl DbConfigBuilder {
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

    pub fn segment_flush_interval(mut self, segment_flush_interval: Duration) -> Self {
        self.db_config.segment_flush_interval = segment_flush_interval;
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
            ..
        } = self.db_config;
        if max_buffer_samples < buffer_flush_threshold_samples {
            return Err(DbError::Config(format!(
                "max_buffer_samples ({max_buffer_samples}) must not be below buffer_flush_threshold_samples ({buffer_flush_threshold_samples})"
            )));
        }
        Ok(self.db_config)
    }
}
