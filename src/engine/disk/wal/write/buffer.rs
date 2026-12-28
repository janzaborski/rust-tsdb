use std::mem;
use std::sync::{Condvar, Mutex};
use std::time::Instant;

use super::super::{config::WalConfig, error::AppendError};
use super::durability::{Lsn, Progress};

/// Records waiting to be written. Writers encode outside the lock and only
/// copy in under it, the flusher swaps the whole Vec out.
pub(crate) struct WalBuffer {
    inner: Mutex<Inner>,
    flush_threshold: usize,
    wake: Condvar,
    group_commit_bytes: Option<usize>,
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
    pub(crate) fn new(
        capacity: usize,
        flush_threshold: usize,
        start_lsn: Lsn,
        group_commit_bytes: Option<usize>,
    ) -> Self {
        Self {
            inner: Mutex::new(Inner {
                buffer: Vec::with_capacity(capacity),
                end_lsn: start_lsn,
                closed: false,
                prune_target: None,
            }),
            wake: Condvar::new(),
            flush_threshold,
            group_commit_bytes,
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

        let after = inner.buffer.len();
        let end_lsn = inner.end_lsn;
        let crossed = |threshold| before < threshold && after >= threshold;
        let should_wake = before == 0
            || crossed(self.flush_threshold)
            || self.group_commit_bytes.is_some_and(crossed);

        drop(inner);

        if should_wake {
            self.wake.notify_one();
        }

        Ok(end_lsn)
    }

    pub(super) fn metric_progress(&self) -> (usize, u64) {
        let inner = self.inner.lock().unwrap();
        (inner.buffer.len(), inner.end_lsn.0)
    }

    pub(crate) fn end_lsn(&self) -> Lsn {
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

        let clamped = target.min(inner.end_lsn);
        inner.prune_target = Some(inner.prune_target.map_or(clamped, |t| t.max(clamped)));

        drop(inner);
        self.wake.notify_one();
    }

    pub(super) fn notify_waiter(&self) {
        drop(self.inner.lock().unwrap());
        self.wake.notify_one();
    }

    pub(super) fn take_work(
        &self,
        spare: &mut Vec<u8>,
        progress: &Progress,
        cfg: &WalConfig,
    ) -> FlushWork {
        let mut inner = self.inner.lock().unwrap();
        let mut flush_deadline: Option<Instant> = None;
        let mut group_commit_deadline: Option<Instant> = None;

        loop {
            if let Some(target) = inner.prune_target
                && (progress.written() >= target || inner.buffer.is_empty())
            {
                inner.prune_target = None;
                return FlushWork::Prune(target);
            }

            if !inner.buffer.is_empty() {
                let now = Instant::now();
                let flush_due = *flush_deadline.get_or_insert(now + cfg.flush_interval);

                let group_commit_ready = if progress.has_waiters() {
                    match cfg.group_commit {
                        None => true,
                        Some(gc) if inner.buffer.len() >= gc.bytes.get() => true,
                        Some(gc) => {
                            let gc_due = *group_commit_deadline.get_or_insert(now + gc.delay);
                            now >= gc_due
                        }
                    }
                } else {
                    group_commit_deadline = None;
                    false
                };

                let should_write = inner.closed
                    || inner.prune_target.is_some()
                    || inner.buffer.len() >= self.flush_threshold
                    || group_commit_ready
                    || now >= flush_due;

                if should_write {
                    mem::swap(&mut inner.buffer, spare);
                    return FlushWork::Write {
                        end_lsn: inner.end_lsn,
                    };
                }

                let next_wake = match group_commit_deadline {
                    Some(gc_due) => flush_due.min(gc_due),
                    None => flush_due,
                };
                let wait_for = next_wake.saturating_duration_since(now);
                inner = self.wake.wait_timeout(inner, wait_for).unwrap().0;

                continue;
            }

            if inner.closed {
                return FlushWork::Closed;
            }

            flush_deadline = None;
            group_commit_deadline = None;
            inner = self.wake.wait(inner).unwrap();
        }
    }
}
