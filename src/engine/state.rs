use std::sync::{
    Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
    atomic::{AtomicU8, Ordering},
};

/// Lifecycle of a `Db`. It starts `Running`.
/// A failed segment write moves it to `Failed` and `shutdown` to `Stopped`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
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

    fn transition(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Running, Self::Failed) => Some(Self::Failed),
            (Self::Running, Self::Stopped) => Some(Self::Stopped),
            _ => None,
        }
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

struct DbStateCell(AtomicU8);

impl DbStateCell {
    fn new(db_state: DbState) -> Self {
        Self(AtomicU8::new(db_state as u8))
    }

    fn load(&self) -> DbState {
        DbState::from_u8(self.0.load(Ordering::Acquire))
    }

    fn try_transition(&self, db_state: DbState) -> Result<DbState, DbState> {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |state_u8| {
                DbState::from_u8(state_u8)
                    .transition(db_state)
                    .map(|s| s as u8)
            })
            .map(DbState::from_u8)
            .map_err(DbState::from_u8)
    }
}

pub(crate) trait Lockable {
    type Guard;
    fn lock(self) -> Self::Guard;
}

pub(crate) struct Read<'a, T>(pub(crate) &'a RwLock<T>);
pub(crate) struct Write<'a, T>(pub(crate) &'a RwLock<T>);

impl<'a, T> Lockable for &'a Mutex<T> {
    type Guard = MutexGuard<'a, T>;

    fn lock(self) -> Self::Guard {
        Mutex::lock(self).unwrap()
    }
}

impl<'a, T> Lockable for Read<'a, T> {
    type Guard = RwLockReadGuard<'a, T>;

    fn lock(self) -> Self::Guard {
        self.0.read().unwrap()
    }
}

impl<'a, T> Lockable for Write<'a, T> {
    type Guard = RwLockWriteGuard<'a, T>;

    fn lock(self) -> Self::Guard {
        self.0.write().unwrap()
    }
}

pub(crate) struct DbStateManager {
    db_state_cell: DbStateCell,
}

impl DbStateManager {
    pub(crate) fn new() -> Self {
        Self {
            db_state_cell: DbStateCell::new(DbState::Running),
        }
    }

    pub(crate) fn get_state(&self) -> DbState {
        self.db_state_cell.load()
    }

    pub(crate) fn fail(&self) -> Result<DbState, DbState> {
        self.db_state_cell.try_transition(DbState::Failed)
    }

    pub(crate) fn stop(&self) -> Result<DbState, DbState> {
        self.db_state_cell.try_transition(DbState::Stopped)
    }

    pub(crate) fn lock_if_running<L: Lockable>(&self, lock: L) -> Result<L::Guard, DbState> {
        let guard = lock.lock();
        let state = self.get_state();
        if state.is_running() {
            Ok(guard)
        } else {
            Err(state)
        }
    }
}
