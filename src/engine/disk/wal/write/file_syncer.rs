use std::io;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Instant;

use super::super::{Shared, config::WalConfig};
use super::{durability::Lsn, sync};

pub(super) struct WalFileSyncer {
    handle: Option<JoinHandle<()>>,
}

impl WalFileSyncer {
    fn sync_loop(shared: &Shared, cfg: &WalConfig) {
        let mut last = Lsn(0);
        let mut deadline = Instant::now() + cfg.sync_interval;

        while !shared.buffer.is_closed() {
            thread::park_timeout(deadline.saturating_duration_since(Instant::now()));

            if Instant::now() < deadline {
                continue;
            }
            deadline = Instant::now() + cfg.sync_interval;

            let w = shared.progress.written();
            if w > last {
                let file = Arc::clone(&shared.sync_file.lock().unwrap());
                sync(shared, "fdatasync", || file.sync_data());
                last = w;
            }
        }
    }

    pub(super) fn spawn(shared: &Arc<Shared>, cfg: &WalConfig) -> io::Result<Self> {
        let syncer = {
            let (shared, cfg) = (Arc::clone(shared), cfg.clone());
            thread::Builder::new()
                .name("wal-sync".into())
                .spawn(move || Self::sync_loop(&shared, &cfg))?
        };

        Ok(Self {
            handle: Some(syncer),
        })
    }

    pub(super) fn take(&mut self) -> Option<JoinHandle<()>> {
        self.handle.take()
    }
}
