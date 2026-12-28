use std::cell::RefCell;
use std::sync::Arc;

use super::super::{Shared, error::AppendError, format::codec::RecordEncoder};
use super::durability::{Durability, Lsn};
use crate::model::{LabelSet, Sample, SeriesId};

const SCRATCH_KEEP: usize = 1 << 20;

thread_local! {
    /// Per-thread encoding buffer: a record is built here without any lock,
    /// then copied into `WalBuffer`.
    static SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Handle for appending to the WAL and waiting on durability.
#[derive(Clone)]
pub struct WalWriter {
    shared: Arc<Shared>,
}

impl WalWriter {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        Self { shared }
    }

    pub fn append<'a, 'b, S, M>(&self, series: S, samples: M) -> Result<Lsn, AppendError>
    where
        S: IntoIterator<Item = (SeriesId, &'a LabelSet)>,
        M: IntoIterator<Item = (SeriesId, &'b [Sample])>,
    {
        self.append_with(|enc| {
            for (id, labels) in series {
                enc.series(id, labels)?;
            }
            for (id, s) in samples {
                enc.samples(id, s)?;
            }

            Ok(())
        })
    }

    pub fn append_samples<'b, M>(&self, samples: M) -> Result<Lsn, AppendError>
    where
        M: IntoIterator<Item = (SeriesId, &'b [Sample])>,
    {
        self.append(std::iter::empty::<(SeriesId, &LabelSet)>(), samples)
    }

    pub async fn wait(&self, lsn: Lsn, level: Durability) {
        self.shared
            .progress
            .wait(lsn, level, || self.shared.buffer.notify_waiter())
            .await
    }

    pub fn written_lsn(&self) -> Lsn {
        self.shared.progress.written()
    }

    pub(crate) fn metric_progress(&self) -> (usize, u64, u64, usize) {
        let start = self.shared.start_lsn.0;
        let written = self.shared.progress.written().0.saturating_sub(start);
        let (queued, appended) = self.shared.buffer.metric_progress();
        (
            queued,
            appended.saturating_sub(start),
            written,
            self.shared.progress.waiter_count(),
        )
    }

    fn append_with(
        &self,
        fill: impl FnOnce(&mut RecordEncoder<'_>) -> Result<(), AppendError>,
    ) -> Result<Lsn, AppendError> {
        SCRATCH.with_borrow_mut(|buf| {
            let mut enc = RecordEncoder::new(buf);
            let result = match fill(&mut enc) {
                Err(error) => Err(error),
                Ok(()) if enc.is_empty() => self.shared.buffer.check_open_end_lsn(),
                Ok(()) => {
                    enc.finish();
                    self.shared.buffer.append(buf)
                }
            };

            if buf.capacity() > SCRATCH_KEEP {
                buf.clear();
                buf.shrink_to(SCRATCH_KEEP);
            }

            result
        })
    }
}
