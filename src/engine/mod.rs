//! The storage engine: in-memory series, the write-ahead log and data segments.

mod config;
pub(crate) mod db;
pub mod disk;
mod error;
pub mod memory;
pub(crate) mod metrics;
pub(crate) mod query_context;
mod segment_flusher;
mod state;

pub use config::{
    DEFAULT_BUFFER_FLUSH_THRESHOLD_SAMPLES, DEFAULT_DURABILITY, DEFAULT_MAX_BUFFER_SAMPLES,
    DEFAULT_SEGMENT_FLUSH_INTERVAL, DbConfig, DbConfigBuilder,
};

pub use db::{Db, SeriesResult, WriteBatch};
pub use error::{DbError, QueryError, StorageError, WriteError};
pub use memory::index::{Index, SharedIndex};
pub use memory::series::Series;
pub(crate) use query_context::QueryCancellation;
pub use query_context::{CancelReason, Cancelled, QueryContext, TooManySamples};
pub use state::DbState;
