use std::mem;
use std::sync::{Condvar, Mutex};

use crate::engine::disk::wal::WalConfig;
use crate::engine::disk::wal::write::durability::Progress;

use super::super::error::AppendError;
use super::durability::Lsn;

/// Records waiting to be written. Writers encode outside the lock and only
/// copy in under it, the flusher swaps the whole Vec out.
pub(crate) struct WalBuffer {
    inner: Mutex<Inner>,
    flush_threshold: usize,
    wake: Condvar,
}

struct Inner {
    buffer: Vec<u8>,
    end_lsn: Lsn,
    closed: bool,
    prune_target: Option<Lsn>,
}

pub(super) enum FlushWork {
    Write { end_lsn: Lsn },
    Prune(Lsn),
    Closed,
}

impl WalBuffer {
    pub(crate) fn new(capacity: usize, flush_threshold: usize, start_lsn: Lsn) -> Self {
        Self {
            inner: Mutex::new(Inner {
                buffer: Vec::with_capacity(capacity),
                end_lsn: start_lsn,
                closed: false,
                prune_target: None,
            }),
            wake: Condvar::new(),
            flush_threshold,
        }
    }

    pub(super) fn append(&self, record: &[u8]) -> Result<Lsn, AppendError> {
        let mut inner = self.inner.lock().unwrap();

        if inner.closed {
            return Err(AppendError::Closed);
        }

        let before = inner.buffer.len();
        inner.buffer.extend_from_slice(record);
        inner.end_lsn.0 += record.len() as u64;

        if before == 0
            || before < self.flush_threshold && inner.buffer.len() >= self.flush_threshold
        {
            self.wake.notify_one();
        }

        Ok(inner.end_lsn)
    }

    pub(super) fn metric_progress(&self) -> (usize, u64) {
        let inner = self.inner.lock().unwrap();
        (inner.buffer.len(), inner.end_lsn.0)
    }

    pub(super) fn end_lsn(&self) -> Lsn {
        self.inner.lock().unwrap().end_lsn
    }

    pub(crate) fn close(&self) {
        self.inner.lock().unwrap().closed = true;
        self.wake.notify_all();
    }

    pub(super) fn check_open_end_lsn(&self) -> Result<Lsn, AppendError> {
        let inner = self.inner.lock().unwrap();
        if inner.closed {
            Err(AppendError::Closed)
        } else {
            Ok(inner.end_lsn)
        }
    }

    pub(crate) fn request_prune(&self, target: Lsn) {
        let mut inner = self.inner.lock().unwrap();
        inner.prune_target = Some(inner.prune_target.map_or(target, |t| t.max(target)));
        self.wake.notify_one();
    }

    pub(crate) fn notify_waiter(&self) {
        drop(self.inner.lock().unwrap());
        self.wake.notify_one();
    }

    pub(super) fn take_work(
        &self,
        spare: &mut Vec<u8>,
        progress: &Progress,
        cfg: &WalConfig,
    ) -> FlushWork {
    }
}
