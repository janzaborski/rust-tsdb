//! The storage engine: in-memory series, the write-ahead log and data segments.

use thiserror::Error;

pub(crate) mod db;
pub mod disk;
pub mod memory;
pub(crate) mod metrics;

pub use memory::index::{Index, SharedIndex};
pub use memory::series::Series;

#[derive(Error, Debug)]
pub enum StorageError {
    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("Corrupt segment: {0}")]
    CorruptSegment(String),

    #[error(transparent)]
    Serialization(#[from] serde_json::Error),
}
