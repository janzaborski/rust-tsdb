use thiserror::Error;

use crate::engine::disk::wal::WalError;
use crate::engine::{Cancelled, DbState, TooManySamples};

/// Errors from opening, flushing and shutting down the database.
#[derive(Error, Debug)]
pub enum DbError {
    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Wal(#[from] WalError),

    #[error("invalid database config: {0}")]
    Config(String),

    #[error("database state: {0}")]
    Unavailable(#[from] DbState),
}

/// Errors from `Db::write`.
#[derive(Error, Debug)]
pub enum WriteError {
    #[error("database state: {0}")]
    Unavailable(#[from] DbState),

    #[error("write too large: {0} bytes")]
    TooLarge(usize),

    #[error("buffer is full ({buffered_samples} of {max_buffer_samples} samples), retry later")]
    Overloaded {
        buffered_samples: usize,
        max_buffer_samples: usize,
    },
}

/// Errors from `Db::query`.
#[derive(Error, Debug)]
pub enum QueryError {
    #[error("invalid time range: start ({start}) must not exceed end ({end})")]
    InvalidTimeRange { start: u64, end: u64 },

    #[error("database state: {0}")]
    Unavailable(#[from] DbState),

    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Cancelled(#[from] Cancelled),

    #[error(transparent)]
    TooManySamples(#[from] TooManySamples),
}

#[derive(Error, Debug)]
pub enum StorageError {
    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("Corrupt segment: {0}")]
    CorruptSegment(String),

    #[error(transparent)]
    Serialization(#[from] serde_json::Error),
}
