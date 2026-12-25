use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

use crate::DbError;
use crate::engine::db::DbShared;

pub(crate) struct SegmentFlusher {
    thread: Thread,
    join_handle: Mutex<Option<JoinHandle<()>>>,
    stop_requested: Arc<AtomicBool>,
}

impl SegmentFlusher {
    pub(crate) fn spawn(
        db_shared: Arc<DbShared>,
        segment_flush_interval: Duration,
    ) -> io::Result<Self> {
        let segment_flush_interval =
            (!segment_flush_interval.is_zero()).then_some(segment_flush_interval);

        let stop_requested = Arc::new(AtomicBool::new(false));

        let join_handle = thread::Builder::new().name("segment-flush".into()).spawn({
            let stop_requested = Arc::clone(&stop_requested);
            move || run(&db_shared, &stop_requested, segment_flush_interval)
        })?;

        Ok(Self {
            thread: join_handle.thread().clone(),
            join_handle: Mutex::new(Some(join_handle)),
            stop_requested,
        })
    }

    pub(crate) fn wake(&self) {
        self.thread.unpark();
    }

    pub(crate) fn stop(&self) {
        self.stop_requested.store(true, Ordering::Release);
        self.thread.unpark();

        if let Some(join_handle) = self.join_handle.lock().unwrap().take()
            && join_handle.join().is_err()
        {
            tracing::error!("segment flusher panicked");
        }
    }
}

impl Drop for SegmentFlusher {
    fn drop(&mut self) {
        self.stop();
    }
}

fn run(
    db_shared: &DbShared,
    stop_requested: &AtomicBool,
    segment_flush_interval: Option<Duration>,
) {
    let next_deadline = || segment_flush_interval.map(|interval| Instant::now() + interval);
    let mut periodic_flush_deadline = next_deadline();

    loop {
        match periodic_flush_deadline {
            Some(deadline) => {
                thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
            }
            None => thread::park(),
        }

        if stop_requested.load(Ordering::Acquire) || !db_shared.is_running() {
            return;
        }

        let periodic_flush_due =
            periodic_flush_deadline.is_some_and(|deadline| Instant::now() >= deadline);

        if periodic_flush_due || db_shared.buffer_is_full() {
            match db_shared.flush() {
                Ok(()) => {}
                Err(DbError::Unavailable(_)) => return,
                Err(flush_error) => {
                    tracing::warn!(%flush_error, "background flush failed");

                    if !db_shared.is_running() {
                        return;
                    }
                }
            }

            periodic_flush_deadline = next_deadline();
        }
    }
}
