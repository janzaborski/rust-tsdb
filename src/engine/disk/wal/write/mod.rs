pub(super) mod buffer;
pub(super) mod buffer_writer;
pub(super) mod durability;
mod file_syncer;
pub(super) mod file_writer;

use std::io;
use std::sync::Arc;
use std::time::Instant;

use super::{Shared, config::WalConfig, format::segment::ActiveWalSegment};
use crate::engine::metrics::Metric;
use file_syncer::WalFileSyncer;
use file_writer::WalFileWriter;

fn fatal(what: &str, e: &io::Error) -> ! {
    eprintln!("wal: {what} failed: {e}; aborting (recovery will replay the log)");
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
        for h in [self.file_writer.take(), self.file_syncer.take()]
            .into_iter()
            .flatten()
        {
            h.thread().unpark();
            h.join()
                .map_err(|_| io::Error::other("wal thread panicked"))?;
        }

        Ok(())
    }

    pub(super) fn spawn(
        shared: &Arc<Shared>,
        segment: ActiveWalSegment,
        cfg: &WalConfig,
    ) -> io::Result<Self> {
        Ok(Self {
            file_writer: WalFileWriter::spawn(shared, segment, cfg)?,
            file_syncer: WalFileSyncer::spawn(shared, cfg)?,
        })
    }
}
