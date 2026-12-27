use std::io;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use super::super::{
    Shared, config::WalConfig, format::segment::ActiveWalSegment, format::segment::WalSegmentId,
};
use super::{buffer::Taken, durability::Lsn, fatal, sync};
use crate::engine::metrics::Metric;

/// Hands the id of the segment closed at a cut back to `Wal::wait_cut`.
#[derive(Default)]
pub(crate) struct Cut {
    state: Mutex<Option<u64>>,
    done: Condvar,
}

impl Cut {
    fn finish(&self, closed: u64) {
        let mut st = self.state.lock().unwrap();
        *st = Some(closed);
        self.done.notify_all();
    }

    pub(crate) fn wait(&self) -> u64 {
        let st = self.state.lock().unwrap();
        let mut st = self.done.wait_while(st, |s| s.is_none()).unwrap();
        st.take().expect("set by finish")
    }
}

pub(super) struct WalFileWriter {
    handle: Option<JoinHandle<()>>,
}

impl WalFileWriter {
    pub(super) fn spawn(
        shared: &Arc<Shared>,
        segment: ActiveSegment,
        cfg: &WalConfig,
    ) -> io::Result<Self> {
        let writer = {
            let (shared, cfg) = (Arc::clone(shared), cfg.clone());
            thread::Builder::new()
                .name("wal-flush".into())
                .spawn(move || Self::write_loop(&shared, segment, &cfg))?
        };

        shared.progress.set_flusher(writer.thread().clone());

        Ok(Self {
            handle: Some(writer),
        })
    }

    fn write_loop(shared: &Shared, mut seg: ActiveSegment, cfg: &WalConfig) {
        let progress = &shared.progress;
        let group_commit = cfg.group_commit;
        let buffer_capacity = cfg.buffer_capacity.get();
        let flush_threshold = cfg.flush_threshold.get();

        let mut spare = Vec::with_capacity(buffer_capacity);

        loop {
            let closing = shared.buffer.is_closed();

            if let Some(gc) = group_commit
                && !closing
                && progress.has_waiters()
                && shared.buffer.len() < gc.bytes.get()
            {
                thread::sleep(gc.delay);
            }

            match shared.buffer.take(&mut spare) {
                Some(Taken { end, cut }) => {
                    let n = spare.len();

                    if n > 0 {
                        write_batch(shared, &mut seg, &mut spare, end, cfg);
                    }
                    if cut {
                        let closed = rotate(&mut seg, shared, cfg);
                        shared.cut.finish(closed);
                        continue;
                    }
                    if closing || n >= flush_threshold || progress.has_waiters() {
                        continue;
                    }
                }
                None if closing => break,
                None => {}
            }

            thread::park_timeout(cfg.flush_interval);
        }

        sync(shared, "final fdatasync", || seg.sync());
    }

    pub(super) fn take(&mut self) -> Option<JoinHandle<()>> {
        self.handle.take()
    }
}

fn write_batch(
    shared: &Shared,
    seg: &mut ActiveSegment,
    spare: &mut Vec<u8>,
    end: Lsn,
    cfg: &WalConfig,
) {
    if seg.written() >= cfg.segment_max_bytes.get() {
        rotate(seg, shared, cfg);
    }

    seg.write(spare, cfg.use_writeback)
        .unwrap_or_else(|e| fatal("write", &e));

    shared.metrics.set(Metric::WalActiveBytes, seg.written());
    shared.progress.publish_written(end);

    spare.clear();
    if spare.capacity() > 4 * cfg.buffer_capacity.get() {
        spare.shrink_to(cfg.buffer_capacity.get());
    }
}

fn rotate(seg: &mut ActiveWalSegment, shared: &Shared, cfg: &WalConfig) -> WalSegmentId {
    let closed = seg.info.id;

    sync(shared, "fdatasync on rotation", || seg.sync());

    *seg = ActiveWalSegment::create(&cfg.dir, closed.next())
        .unwrap_or_else(|e| fatal("segment creation", &e));

    *shared.sync_file.lock().unwrap() = seg.file();
    shared
        .active_segment
        .store(closed.next().0, Ordering::Relaxed);
    shared.metrics.set(Metric::WalActiveBytes, 0);
    shared.metrics.add(Metric::WalRotations, 1);

    closed
}
