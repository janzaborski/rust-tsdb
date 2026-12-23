use std::cell::Cell;

use thiserror::Error;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, Error)]
#[error("query cancelled")]
pub struct Cancelled;

#[derive(Clone, Copy, Debug, Error)]
#[error("query would load more than {max_samples} samples")]
pub struct TooManySamples {
    pub max_samples: usize,
}

#[derive(Debug)]
pub struct QueryContext {
    cancellation: CancellationToken,
    max_samples: usize,
    loaded_samples: Cell<usize>,
}

impl QueryContext {
    pub(crate) fn new(cancellation: CancellationToken, max_samples: usize) -> Self {
        Self {
            cancellation,
            max_samples,
            loaded_samples: Cell::new(0),
        }
    }

    pub fn unlimited() -> Self {
        Self::new(CancellationToken::new(), usize::MAX)
    }

    pub(crate) fn check_cancelled(&self) -> Result<(), Cancelled> {
        if self.cancellation.is_cancelled() {
            Err(Cancelled)
        } else {
            Ok(())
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
