use std::sync::atomic::{AtomicU8, Ordering};

/// Lifecycle of a `Db`. It starts `Running`.
/// A failed segment write moves it to `Failed` and `shutdown` to `Stopped`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DbState {
    Running = 0,
    Failed = 1,
    Stopped = 2,
}

impl DbState {
    fn from_u8(value: u8) -> Self {
        match value {
            0 => DbState::Running,
            1 => DbState::Failed,
            2 => DbState::Stopped,
            _ => unreachable!("only DbState values are stored"),
        }
    }

    pub(crate) fn is_running(self) -> bool {
        self == DbState::Running
    }
}

impl std::fmt::Display for DbState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            DbState::Running => "running",
            DbState::Failed => "failed",
            DbState::Stopped => "stopped",
        })
    }
}

pub(crate) struct DbStateCell(AtomicU8);

impl DbStateCell {
    pub(crate) fn new(db_state: DbState) -> Self {
        Self(AtomicU8::new(db_state as u8))
    }

    pub(crate) fn load(&self) -> DbState {
        DbState::from_u8(self.0.load(Ordering::Acquire))
    }

    pub(crate) fn store(&self, db_state: DbState) {
        self.0.store(db_state as u8, Ordering::Release);
    }
}
