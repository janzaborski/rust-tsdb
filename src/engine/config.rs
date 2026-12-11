use std::num::NonZeroUsize;
use std::path::PathBuf;

use crate::engine::DbError;
use crate::engine::disk::wal::{Durability, WalConfig};

pub const DEFAULT_MAX_BUFFER_SAMPLES: NonZeroUsize = NonZeroUsize::new(100_000).unwrap();
pub const DEFAULT_DURABILITY: Durability = Durability::None;

#[derive(Clone, Debug)]
pub struct DbConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) wal_config: WalConfig,
    pub(crate) max_buffer_samples: NonZeroUsize,
    pub(crate) durability: Durability,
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
                max_buffer_samples: DEFAULT_MAX_BUFFER_SAMPLES,
                durability: DEFAULT_DURABILITY,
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

    pub fn max_buffer_samples(mut self, max_buffer_samples: NonZeroUsize) -> Self {
        self.db_config.max_buffer_samples = max_buffer_samples;
        self
    }

    pub fn durability(mut self, durability: Durability) -> Self {
        self.db_config.durability = durability;
        self
    }

    pub fn build(self) -> Result<DbConfig, DbError> {
        Ok(self.db_config)
    }
}
