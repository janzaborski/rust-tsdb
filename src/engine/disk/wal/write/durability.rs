use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::thread::Thread;

use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lsn(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Durability {
    None,
    Written,
}

impl std::fmt::Display for Durability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("none"),
            Self::Written => f.write_str("written"),
        }
    }
}

impl std::str::FromStr for Durability {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "none" => Ok(Self::None),
            "written" => Ok(Self::Written),
            _ => Err(format!(
                "unknown durability: {s:?} (expected none or written)"
            )),
        }
    }
}

/// The published `written` LSN, a count for group
/// commit and the flusher's handle to wake it.
#[derive(Default)]
pub(crate) struct Progress {
    written: watch::Sender<Lsn>,
    waiters: AtomicUsize,
    flusher: OnceLock<Thread>,
}

fn advance(cur: &mut Lsn, to: Lsn) -> bool {
    if to > *cur {
        *cur = to;
        true
    } else {
        false
    }
}

struct WaiterGuard<'a>(&'a AtomicUsize);

impl<'a> WaiterGuard<'a> {
    fn new(c: &'a AtomicUsize) -> Self {
        c.fetch_add(1, Relaxed);
        Self(c)
    }
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

impl Progress {
    pub(super) fn set_flusher(&self, flusher: Thread) {
        let _ = self.flusher.set(flusher);
    }

    pub(super) fn written(&self) -> Lsn {
        *self.written.borrow()
    }

    pub(super) fn has_waiters(&self) -> bool {
        self.waiter_count() > 0
    }

    pub(super) fn waiter_count(&self) -> usize {
        self.waiters.load(Relaxed)
    }

    pub(crate) fn unpark_flusher(&self) {
        if let Some(t) = self.flusher.get() {
            t.unpark();
        }
    }

    pub(super) fn publish_written(&self, lsn: Lsn) {
        self.written.send_if_modified(|w| advance(w, lsn));
    }

    pub(super) async fn wait(&self, lsn: Lsn, level: Durability) {
        if level == Durability::None || self.written() >= lsn {
            return;
        }
        let _guard = WaiterGuard::new(&self.waiters);
        let mut rx = self.written.subscribe();
        self.unpark_flusher();
        let _ = rx.wait_for(|&curr| curr >= lsn).await;
    }
}
