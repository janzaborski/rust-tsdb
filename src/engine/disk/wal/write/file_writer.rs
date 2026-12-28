use std::fs;
use std::io;
use std::mem;
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use super::super::{
    Shared,
    config::WalConfig,
    format::{
        checkpoint,
        segment::{self, ActiveWalSegment},
    },
    replay::reader::ClosedWalSegment,
};
use super::{buffer::FlushWork, durability::Lsn, fatal, file_syncer::SyncerHandle, sync};
use crate::engine::metrics::Metric;

pub(super) struct WalFileWriter {
    handle: Option<JoinHandle<()>>,
}

struct WriterState {
    shared: Arc<Shared>,
    active_wal_segment: ActiveWalSegment,
    closed_wal_segments: Vec<ClosedWalSegment>,
    last_checkpoint_lsn: Lsn,
    syncer: Arc<SyncerHandle>,
    cfg: WalConfig,
}

impl WalFileWriter {
    pub(super) fn spawn(
        shared: Arc<Shared>,
        active_wal_segment: ActiveWalSegment,
        closed_wal_segments: Vec<ClosedWalSegment>,
        last_checkpoint_lsn: Lsn,
        syncer: Arc<SyncerHandle>,
        cfg: &WalConfig,
    ) -> io::Result<Self> {
        let state = WriterState {
            shared,
            active_wal_segment,
            closed_wal_segments,
            last_checkpoint_lsn,
            syncer,
            cfg: cfg.clone(),
        };

        let writer = thread::Builder::new()
            .name("wal-writer".into())
            .spawn(move || state.run())?;

        Ok(Self {
            handle: Some(writer),
        })
    }

    pub(super) fn join(&mut self) -> io::Result<()> {
        if let Some(handle) = self.handle.take() {
            handle
                .join()
                .map_err(|_| io::Error::other("wal file writer panicked"))?;
        }

        Ok(())
    }
}

impl WriterState {
    fn run(mut self) {
        let mut spare = Vec::with_capacity(self.cfg.buffer_capacity.get());

        loop {
            match self
                .shared
                .buffer
                .take_work(&mut spare, &self.shared.progress, &self.cfg)
            {
                FlushWork::Write { end_lsn } => self.write_batch(&mut spare, end_lsn),
                FlushWork::Prune(target_lsn) => self.prune(target_lsn),
                FlushWork::Closed => break,
            }
        }

        if self.active_wal_segment.written() > 0 {
            sync(&self.shared, "final fdatasync", || {
                self.active_wal_segment.sync()
            });
        }
    }

    fn write_batch(&mut self, spare: &mut Vec<u8>, end_lsn: Lsn) {
        if self.active_wal_segment.written() >= self.cfg.segment_max_bytes.get() {
            self.rotate(true);
        }

        self.active_wal_segment
            .write(spare, self.cfg.use_writeback)
            .unwrap_or_else(|e| fatal("write", &e));

        self.shared
            .metrics
            .set(Metric::WalActiveBytes, self.active_wal_segment.written());
        self.shared.progress.publish_written(end_lsn);

        spare.clear();
        if spare.capacity() > 4 * self.cfg.buffer_capacity.get() {
            spare.shrink_to(self.cfg.buffer_capacity.get());
        }
    }

    fn rotate(&mut self, sync_closed: bool) {
        let closed_id = self.active_wal_segment.info.id;
        let closed_end_lsn = self.active_wal_segment.end_lsn();

        if sync_closed {
            sync(&self.shared, "fdatasync on rotation", || {
                self.active_wal_segment.sync()
            });
        }

        let next_wal_segment =
            ActiveWalSegment::create(&self.cfg.dir, closed_id.next(), closed_end_lsn)
                .unwrap_or_else(|e| fatal("segment creation", &e));

        let closed_wal_segment = mem::replace(&mut self.active_wal_segment, next_wal_segment);
        self.closed_wal_segments.push(ClosedWalSegment {
            path: closed_wal_segment.info.path,
            end_lsn: closed_end_lsn,
        });

        self.syncer.update_target(
            self.active_wal_segment.file(),
            self.active_wal_segment.first_lsn(),
        );
        self.shared.metrics.set(Metric::WalActiveBytes, 0);
        self.shared.metrics.add(Metric::WalRotations, 1);
    }

    fn prune(&mut self, target_lsn: Lsn) {
        if target_lsn > self.last_checkpoint_lsn {
            checkpoint::write_checkpoint_lsn(&self.cfg.dir, target_lsn)
                .unwrap_or_else(|e| fatal("checkpoint write", &e));
            self.last_checkpoint_lsn = target_lsn;
        }

        if self.active_wal_segment.written() > 0 && self.active_wal_segment.end_lsn() <= target_lsn
        {
            self.rotate(false);
        }

        let mut removed_count = 0u64;
        self.closed_wal_segments.retain(|seg| {
            if seg.end_lsn <= target_lsn {
                fs::remove_file(&seg.path).unwrap_or_else(|e| fatal("segment removal", &e));
                removed_count += 1;
                false
            } else {
                true
            }
        });

        if removed_count > 0 {
            segment::sync_dir(&self.cfg.dir).unwrap_or_else(|e| fatal("dir sync after prune", &e));
            self.shared.metrics.add(Metric::WalRemoved, removed_count);
        }
    }
}
