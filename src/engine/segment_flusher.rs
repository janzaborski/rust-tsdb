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
        retention_interval: Option<Duration>,
    ) -> io::Result<Self> {
        let segment_flush_interval =
            (!segment_flush_interval.is_zero()).then_some(segment_flush_interval);

        let stop_requested = Arc::new(AtomicBool::new(false));

        let join_handle = thread::Builder::new().name("segment-flush".into()).spawn({
            let stop_requested = Arc::clone(&stop_requested);
            move || {
                run(
                    &db_shared,
                    &stop_requested,
                    segment_flush_interval,
                    retention_interval,
                )
            }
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
    retention_interval: Option<Duration>,
) {
    let next_flush = || segment_flush_interval.map(|interval| Instant::now() + interval);
    let next_retention = || retention_interval.map(|interval| Instant::now() + interval);
    let mut flush_deadline = next_flush();
    let mut retention_deadline = next_retention();

    loop {
        match next_deadline(flush_deadline, retention_deadline) {
            Some(deadline) => {
                thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
            }
            None => thread::park(),
        }

        if stop_requested.load(Ordering::Acquire) || !db_shared.is_running() {
            return;
        }

        let periodic_flush_due = flush_deadline.is_some_and(|deadline| Instant::now() >= deadline);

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

            flush_deadline = next_flush();
        }

        if retention_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            if db_shared.expire_segments().is_err() {
                return;
            }
            retention_deadline = next_retention();
        }
    }
}

fn next_deadline(flush: Option<Instant>, retention: Option<Instant>) -> Option<Instant> {
    flush.into_iter().chain(retention).min()
}

#[test]
fn retention_deadline_is_independent_of_periodic_and_threshold_flushes() {
    let now = Instant::now();
    let earlier = Some(now + Duration::from_secs(1));
    let later = Some(now + Duration::from_secs(2));
    assert_eq!(next_deadline(None, None), None);
    assert_eq!(next_deadline(earlier, None), earlier);
    assert_eq!(next_deadline(None, earlier), earlier);
    assert_eq!(next_deadline(earlier, later), earlier);
    assert_eq!(next_deadline(later, earlier), earlier);
    assert_eq!(next_deadline(earlier, earlier), earlier);
}
