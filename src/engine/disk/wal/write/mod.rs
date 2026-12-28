pub(super) mod buffer;
pub(super) mod buffer_writer;
pub(super) mod durability;
mod file_syncer;
mod file_writer;

use std::io;
use std::sync::Arc;
use std::time::Instant;

use super::{
    Shared, config::WalConfig, format::segment::ActiveWalSegment, replay::reader::ClosedWalSegment,
};
use crate::engine::metrics::Metric;
use durability::Lsn;
use file_syncer::{SyncerHandle, WalFileSyncer};
use file_writer::WalFileWriter;

fn fatal(what: &str, e: &io::Error) -> ! {
    tracing::error!("wal: {what} failed: {e}. Aborting (recovery will replay the log)");
    std::process::abort();
}

fn sync(shared: &Shared, operation: &str, sync_file: impl FnOnce() -> io::Result<()>) {
    let started = Instant::now();
    sync_file().unwrap_or_else(|error| fatal(operation, &error));
    shared.metrics.time(Metric::WalSyncTime, started.elapsed());
    shared.metrics.add(Metric::WalSyncs, 1);
}

pub(super) struct WalWorkers {
    file_writer: WalFileWriter,
    file_syncer: WalFileSyncer,
}

impl WalWorkers {
    pub(super) fn join(&mut self) -> io::Result<()> {
        let writer = self.file_writer.join();
        let syncer = self.file_syncer.stop_and_join();
        writer.and(syncer)
    }

    pub(super) fn spawn(
        shared: Arc<Shared>,
        active_wal_segment: ActiveWalSegment,
        closed_wal_segments: Vec<ClosedWalSegment>,
        checkpoint_lsn: Lsn,
        cfg: &WalConfig,
    ) -> io::Result<Self> {
        let syncer_handle = Arc::new(SyncerHandle::new(
            active_wal_segment.file(),
            active_wal_segment.first_lsn(),
        ));

        let mut file_writer = WalFileWriter::spawn(
            Arc::clone(&shared),
            active_wal_segment,
            closed_wal_segments,
            checkpoint_lsn,
            Arc::clone(&syncer_handle),
            cfg,
        )?;

        let file_syncer =
            match WalFileSyncer::spawn(Arc::clone(&shared), syncer_handle, cfg.sync_interval) {
                Ok(file_syncer) => file_syncer,
                Err(error) => {
                    shared.buffer.close();
                    let _ = file_writer.join();
                    return Err(error);
                }
            };

        Ok(Self {
            file_writer,
            file_syncer,
        })
    }
}
