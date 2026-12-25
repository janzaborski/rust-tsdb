use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use thiserror::Error;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelReason {
    ClientDisconnected = 1,
    TimedOut = 2,
    Shutdown = 3,
}

impl CancelReason {
    fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::ClientDisconnected),
            2 => Some(Self::TimedOut),
            3 => Some(Self::Shutdown),
            _ => None,
        }
    }
}

impl std::fmt::Display for CancelReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ClientDisconnected => "client disconnected",
            Self::TimedOut => "timed out",
            Self::Shutdown => "query runtime is shut down",
        })
    }
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("query cancelled: {0}")]
pub struct Cancelled(pub CancelReason);

#[derive(Clone, Copy, Debug, Error)]
#[error("query would load more than {max_samples} samples")]
pub struct TooManySamples {
    pub max_samples: usize,
}

#[derive(Debug)]
pub(crate) struct QueryCancellation {
    shut_down: Arc<AtomicBool>,
    local_reason: Arc<AtomicU8>,
}

impl QueryCancellation {
    pub(crate) fn new(shut_down: Arc<AtomicBool>, local_reason: Arc<AtomicU8>) -> Self {
        Self {
            shut_down,
            local_reason,
        }
    }

    fn check(&self) -> Result<(), Cancelled> {
        if let Some(reason) = CancelReason::from_u8(self.local_reason.load(Ordering::Acquire)) {
            return Err(Cancelled(reason));
        }

        if self.shut_down.load(Ordering::Acquire) {
            return Err(Cancelled(CancelReason::Shutdown));
        }

        Ok(())
    }
}

#[derive(Debug)]
pub struct QueryContext {
    cancellation: Option<QueryCancellation>,
    max_samples: usize,
    loaded_samples: Cell<usize>,
}

impl QueryContext {
    pub(crate) fn new(cancellation: QueryCancellation, max_samples: usize) -> Self {
        Self {
            cancellation: Some(cancellation),
            max_samples,
            loaded_samples: Cell::new(0),
        }
    }

    pub fn unlimited() -> Self {
        Self {
            cancellation: None,
            max_samples: usize::MAX,
            loaded_samples: Cell::new(0),
        }
    }

    pub(crate) fn check_cancelled(&self) -> Result<(), Cancelled> {
        match &self.cancellation {
            Some(cancellation) => cancellation.check(),
            None => Ok(()),
        }
    }

    pub(crate) fn add_loaded_samples(&self, samples: usize) -> Result<(), TooManySamples> {
        let loaded_samples = self.loaded_samples.get().saturating_add(samples);

        if loaded_samples > self.max_samples {
            return Err(TooManySamples {
                max_samples: self.max_samples,
            });
        }

        self.loaded_samples.set(loaded_samples);

        Ok(())
    }
}
