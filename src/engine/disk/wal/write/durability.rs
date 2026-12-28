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

/// The published `written` LSN and a count for group commit.
pub(crate) struct Progress {
    written: watch::Sender<Lsn>,
}

fn advance(cur: &mut Lsn, to: Lsn) -> bool {
    if to > *cur {
        *cur = to;
        true
    } else {
        false
    }
}

impl Progress {
    pub(crate) fn new(start_lsn: Lsn) -> Self {
        Self {
            written: watch::Sender::new(start_lsn),
        }
    }

    pub(super) fn written(&self) -> Lsn {
        *self.written.borrow()
    }

    pub(super) fn has_waiters(&self) -> bool {
        self.waiter_count() > 0
    }

    pub(super) fn waiter_count(&self) -> usize {
        self.written.receiver_count()
    }

    pub(super) fn publish_written(&self, lsn: Lsn) {
        self.written.send_if_modified(|w| advance(w, lsn));
    }

    pub(super) async fn wait(&self, lsn: Lsn, level: Durability, on_wait: impl FnOnce()) {
        if level == Durability::None || self.written() >= lsn {
            return;
        }

        let mut rx = self.written.subscribe();
        on_wait();
        let _ = rx.wait_for(|&curr| curr >= lsn).await;
    }
}
