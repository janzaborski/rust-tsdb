mod context;
mod cursor;

pub(crate) use context::QueryCancellation;
pub use context::{CancelReason, Cancelled, QueryContext, TooManySamples};
pub use cursor::{QueryCursor, SeriesResult};
