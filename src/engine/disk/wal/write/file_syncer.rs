use std::fs::File;
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::super::Shared;
use super::{durability::Lsn, sync};

pub(super) struct WalFileSyncer {
    handle: Option<JoinHandle<()>>,
    control: Arc<SyncerHandle>,
}

struct SyncTarget {
    file: Arc<File>,
    first_lsn: Lsn,
}

pub(super) struct SyncerHandle {
    target: Mutex<SyncTarget>,
    closed: Mutex<bool>,
    wake: Condvar,
}

impl SyncerHandle {
    pub(super) fn new(file: Arc<File>, first_lsn: Lsn) -> Self {
        Self {
            target: Mutex::new(SyncTarget { file, first_lsn }),
            closed: Mutex::new(false),
            wake: Condvar::new(),
        }
    }

    pub(super) fn update_target(&self, file: Arc<File>, first_lsn: Lsn) {
        let mut target = self.target.lock().unwrap();
        target.file = file;
        target.first_lsn = first_lsn;
    }

    pub(super) fn stop(&self) {
        *self.closed.lock().unwrap() = true;
        self.wake.notify_all();
    }
}

impl WalFileSyncer {
    fn sync_loop(shared: Arc<Shared>, control: Arc<SyncerHandle>, sync_interval: Duration) {
        let mut last = shared.start_lsn;
        let mut deadline = Instant::now() + sync_interval;

        loop {
            let mut closed = control.closed.lock().unwrap();

            while !*closed {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                closed = control.wake.wait_timeout(closed, remaining).unwrap().0;
            }

            if *closed {
                break;
            }

            drop(closed);

            deadline = Instant::now() + sync_interval;

            let written = shared.progress.written();
            if written > last {
                let (file, first_lsn) = {
                    let target = control.target.lock().unwrap();
                    (Arc::clone(&target.file), target.first_lsn)
                };

                if written > first_lsn {
                    sync(&shared, "fdatasync", || file.sync_data());
                }

                last = written;
            }
        }
    }

    pub(super) fn spawn(
        shared: Arc<Shared>,
        control: Arc<SyncerHandle>,
        sync_interval: Duration,
    ) -> io::Result<Self> {
        let syncer = {
            let control = Arc::clone(&control);
            thread::Builder::new()
                .name("wal-sync".into())
                .spawn(move || Self::sync_loop(shared, control, sync_interval))?
        };

        Ok(Self {
            handle: Some(syncer),
            control,
        })
    }

    pub(super) fn stop_and_join(&mut self) -> io::Result<()> {
        self.control.stop();

        if let Some(handle) = self.handle.take() {
            handle
                .join()
                .map_err(|_| io::Error::other("wal syncer panicked"))?;
        }

        Ok(())
    }
}
