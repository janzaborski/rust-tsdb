use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use crate::engine::metrics::{EngineMetrics, Metric};

use crate::engine::disk::segment::SegmentStore;
use crate::engine::disk::wal::{
    AppendError, Durability, Lsn, ReplaySink, Wal, WalConfig, WalError, WalWriter,
};
use crate::engine::{Index, Series, SharedIndex, StorageError};
use crate::model::{LabelSet, Matcher, Sample, SeriesId, TimeRange};
use thiserror::Error;

pub const DEFAULT_MAX_BUFFER_SAMPLES: NonZeroUsize = NonZeroUsize::new(100_000).unwrap();
pub const DEFAULT_DURABILITY: Durability = Durability::None;

#[derive(Clone, Debug)]
pub struct DbConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) wal_config: WalConfig,
    pub(crate) max_buffer_samples: NonZeroUsize,
    pub(crate) durability: Durability,
}

#[must_use]
pub struct DbConfigBuilder {
    db_config: DbConfig,
}

impl DbConfig {
    /// The WAL defaults to `<data_dir>/wal` with default settings.
    pub fn builder(data_dir: impl Into<PathBuf>) -> DbConfigBuilder {
        let data_dir = data_dir.into();
        DbConfigBuilder {
            db_config: Self {
                wal_config: WalConfig::new(data_dir.join("wal")),
                data_dir,
                max_buffer_samples: DEFAULT_MAX_BUFFER_SAMPLES,
                durability: DEFAULT_DURABILITY,
            },
        }
    }

    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self::builder(data_dir).db_config
    }
}

impl DbConfigBuilder {
    pub fn wal_config(mut self, wal_config: WalConfig) -> Self {
        self.db_config.wal_config = wal_config;
        self
    }

    pub fn max_buffer_samples(mut self, max_buffer_samples: NonZeroUsize) -> Self {
        self.db_config.max_buffer_samples = max_buffer_samples;
        self
    }

    pub fn durability(mut self, durability: Durability) -> Self {
        self.db_config.durability = durability;
        self
    }

    pub fn build(self) -> Result<DbConfig, DbError> {
        Ok(self.db_config)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct WriteBatch {
    pub series: Vec<(LabelSet, Vec<Sample>)>,
}

impl WriteBatch {
    pub(crate) fn sample_count(&self) -> u64 {
        self.series
            .iter()
            .map(|(_, samples)| samples.len() as u64)
            .sum()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SeriesResult {
    pub labels: LabelSet,
    pub samples: Vec<Sample>,
}

/// Errors from opening, flushing and shutting down the database.
#[derive(Error, Debug)]
pub enum DbError {
    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Wal(#[from] WalError),

    #[error("invalid database config: {0}")]
    Config(String),

    #[error("database state: {0}")]
    Unavailable(DbState),
}

/// Errors from `Db::write`.
#[derive(Error, Debug)]
pub enum WriteError {
    #[error("database state: {0}")]
    Unavailable(DbState),

    #[error("write too large: {0} bytes")]
    TooLarge(usize),
}

/// Errors from `Db::query`.
#[derive(Error, Debug)]
pub enum QueryError {
    #[error("invalid time range: start ({start}) must not exceed end ({end})")]
    InvalidTimeRange { start: u64, end: u64 },

    #[error("database state: {0}")]
    Unavailable(DbState),

    #[error(transparent)]
    Storage(#[from] StorageError),
}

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

    fn is_running(self) -> bool {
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

struct DbStateCell(AtomicU8);

impl DbStateCell {
    fn new(db_state: DbState) -> Self {
        Self(AtomicU8::new(db_state as u8))
    }

    fn load(&self) -> DbState {
        DbState::from_u8(self.0.load(Ordering::Acquire))
    }

    fn store(&self, db_state: DbState) {
        self.0.store(db_state as u8, Ordering::Release);
    }
}

pub struct Db {
    index: SharedIndex,
    generation: RwLock<u64>,
    disk: Mutex<SegmentStore>,
    wal: Wal,
    wal_writer: WalWriter,
    buffered_samples: AtomicUsize,
    active_samples: AtomicUsize,
    flushing_samples: AtomicUsize,
    pub(crate) metrics: Arc<EngineMetrics>,
    max_buffer_samples: usize,
    db_state: DbStateCell,
    durability: Durability,
}

impl Db {
    pub fn open(db_config: DbConfig) -> Result<Self, DbError> {
        let DbConfig {
            data_dir,
            wal_config,
            max_buffer_samples,
            durability,
        } = db_config;
        let metrics = Arc::new(EngineMetrics::default());
        let mut index = Index::new();
        let (disk, latest) = SegmentStore::open(&data_dir, &mut index, Arc::clone(&metrics))?;
        for (id, timestamp) in latest {
            if let Some(series) = index.get(id) {
                series.lock().restore_newest(timestamp);
            }
        }

        let mut replay = Replay {
            index: &mut index,
            buffered_samples: 0,
        };
        let wal = Wal::open(wal_config, &mut replay, Arc::clone(&metrics))?;
        metrics.set(Metric::ReplaySamples, replay.buffered_samples as u64);
        let active_samples = AtomicUsize::new(replay.buffered_samples);
        let buffered_samples = AtomicUsize::new(replay.buffered_samples);
        let replayed = wal.recovery().last_segment;
        let wal_writer = wal.writer();
        let index = SharedIndex::from(index);

        let db = Self {
            index,
            generation: RwLock::new(1),
            buffered_samples,
            active_samples,
            flushing_samples: AtomicUsize::new(0),
            metrics,
            max_buffer_samples: max_buffer_samples.get(),
            db_state: DbStateCell::new(DbState::Running),
            disk: Mutex::new(disk),
            wal,
            wal_writer,
            durability,
        };

        if let Some(last) = replayed {
            db.flush()?;
            db.wal.remove_through(last)?;
        }

        Ok(db)
    }

    pub fn write(&self, batch: WriteBatch) -> Result<Lsn, WriteError> {
        let started = Instant::now();
        self.metrics.add(Metric::Offered, batch.sample_count());
        let result = self.write_batch(batch);
        self.metrics.time(Metric::WriteTime, started.elapsed());
        self.metrics.add(Metric::Writes, 1);
        if result.is_err() {
            self.metrics.add(Metric::WriteErrors, 1);
        }
        result
    }

    fn write_batch(&self, batch: WriteBatch) -> Result<Lsn, WriteError> {
        let generation = self.generation.read().unwrap();

        let db_state = self.db_state();
        if db_state != DbState::Running {
            return Err(WriteError::Unavailable(db_state));
        }

        let mut new_series: Vec<Arc<Series>> = Vec::new();
        let mut logging = HashSet::new();
        let mut entries: Vec<(Arc<Series>, Vec<Sample>)> = Vec::new();
        for (labels, samples) in batch.series {
            if samples.is_empty() {
                continue;
            }
            let series = self.index.encode(&labels);
            if !series.lock().is_logged(*generation) && logging.insert(series.id) {
                new_series.push(Arc::clone(&series));
            }
            entries.push((series, samples));
        }

        let lsn = self
            .wal_writer
            .append(
                new_series.iter().map(|s| (s.id, &*s.labels)),
                entries.iter().map(|(s, samples)| (s.id, &samples[..])),
            )
            .map_err(|append_error| match append_error {
                AppendError::RecordTooLarge(bytes) => WriteError::TooLarge(bytes),
                AppendError::Closed => unreachable!("WAL closed while Db is alive"),
            })?;

        for series in &new_series {
            series.lock().mark_logged(*generation);
        }

        let (mut accepted, mut duplicate, mut out_of_order) = (0, 0, 0);
        for (series, samples) in entries {
            let mut series = series.lock();
            let mut added = 0;
            for s in samples {
                if series.append(s) {
                    added += 1;
                } else if series.newest() == Some(s.timestamp) {
                    duplicate += 1;
                } else {
                    out_of_order += 1;
                }
            }
            // Publish occupancy before a concurrent flush can take these samples.
            self.active_samples.fetch_add(added, Ordering::Relaxed);
            self.buffered_samples.fetch_add(added, Ordering::Relaxed);
            accepted += added;
        }

        drop(generation);
        self.metrics.add(Metric::Accepted, accepted as u64);
        self.metrics.add(Metric::Duplicate, duplicate);
        self.metrics.add(Metric::OutOfOrder, out_of_order);

        if self.buffered_samples.load(Ordering::Relaxed) >= self.max_buffer_samples
            && let Err(flush_error) = self.flush_if_at_least(self.max_buffer_samples)
        {
            tracing::warn!(%flush_error, "flush triggered by a write failed");
        }

        Ok(lsn)
    }

    pub async fn wait(&self, lsn: Lsn) {
        if self.durability != Durability::None {
            let started = Instant::now();
            self.wal_writer.wait(lsn, self.durability).await;
            self.metrics.time(Metric::WaitTime, started.elapsed());
            self.metrics.add(Metric::Waits, 1);
        }
    }

    pub fn is_running(&self) -> bool {
        self.db_state().is_running()
    }

    /// Stops accepting writes and queries, then flushes everything buffered.
    pub fn shutdown(&self) -> Result<(), DbError> {
        let mut disk = self.disk.lock().unwrap();
        let state = self.db_state();
        if !state.is_running() {
            return Err(DbError::Unavailable(state));
        }
        self.db_state.store(DbState::Stopped);
        self.flush_locked(&mut disk)
    }

    pub fn flush(&self) -> Result<(), DbError> {
        self.flush_if_at_least(1)
    }

    fn flush_if_at_least(&self, min: usize) -> Result<(), DbError> {
        let mut disk = self.disk.lock().unwrap();
        let state = self.db_state();
        if !state.is_running() {
            return Err(DbError::Unavailable(state));
        }
        if self.buffered_samples.load(Ordering::Relaxed) < min {
            return Ok(());
        }
        self.flush_locked(&mut disk)
    }

    fn flush_locked(&self, disk: &mut SegmentStore) -> Result<(), DbError> {
        let started = Instant::now();
        let result = self.flush_to_disk(disk);
        self.metrics.time(Metric::FlushTime, started.elapsed());
        self.metrics.add(Metric::Flushes, 1);
        if result.is_err() {
            self.metrics.add(Metric::FlushErrors, 1);
        }
        result
    }

    fn flush_to_disk(&self, disk: &mut SegmentStore) -> Result<(), DbError> {
        let ticket = {
            let mut generation = self.generation.write().unwrap();
            let ticket = self.wal.mark_cut();
            *generation += 1;
            ticket
        };

        let mut taken = 0;
        let table: Vec<(Arc<Series>, Vec<Sample>)> = self
            .index
            .series(&[])
            .into_iter()
            .filter_map(|s| {
                let samples = {
                    let mut state = s.lock();
                    let samples = state.take_samples();
                    self.active_samples
                        .fetch_sub(samples.len(), Ordering::Relaxed);
                    self.flushing_samples
                        .fetch_add(samples.len(), Ordering::Relaxed);
                    samples
                };
                taken += samples.len();
                (!samples.is_empty()).then_some((s, samples))
            })
            .collect();

        let result = disk.flush(&table);
        drop(table);
        self.flushing_samples.fetch_sub(taken, Ordering::Relaxed);
        if let Err(e) = result {
            self.db_state.store(DbState::Failed);
            return Err(e.into());
        }
        self.buffered_samples.fetch_sub(taken, Ordering::Relaxed);
        self.metrics.add(Metric::Flushed, taken as u64);
        let cut = self.wal.wait_cut(ticket);
        self.wal.remove_through(cut)?;

        Ok(())
    }

    pub(crate) fn metric_index_counts(&self) -> (usize, usize) {
        self.index.metric_counts()
    }

    pub(crate) fn metric_buffer_counts(&self) -> (usize, usize, usize) {
        (
            self.active_samples.load(Ordering::Relaxed),
            self.flushing_samples.load(Ordering::Relaxed),
            self.max_buffer_samples,
        )
    }

    pub(crate) fn metric_wal_progress(&self) -> (usize, u64, u64, usize) {
        self.wal_writer.metric_progress()
    }

    pub(crate) fn catalog(&self, label: Option<&str>) -> Vec<String> {
        self.index.catalog(label)
    }

    pub(crate) fn series_labels(&self, matchers: &[Matcher]) -> Vec<Arc<LabelSet>> {
        self.index
            .series(matchers)
            .into_iter()
            .map(|series| Arc::clone(&series.labels))
            .collect()
    }

    pub fn query(
        &self,
        matchers: &[Matcher],
        range: TimeRange,
    ) -> Result<Vec<SeriesResult>, QueryError> {
        let started = Instant::now();
        let result = self.query_range(matchers, range);
        self.metrics.time(Metric::QueryTime, started.elapsed());
        self.metrics.add(Metric::Queries, 1);
        match &result {
            Ok(series) => {
                self.metrics.add(Metric::Matched, series.len() as u64);
                self.metrics.add(
                    Metric::Returned,
                    series.iter().map(|s| s.samples.len() as u64).sum(),
                );
            }
            Err(_) => self.metrics.add(Metric::QueryErrors, 1),
        }
        result
    }

    fn query_range(
        &self,
        matchers: &[Matcher],
        range: TimeRange,
    ) -> Result<Vec<SeriesResult>, QueryError> {
        if range.start > range.end {
            return Err(QueryError::InvalidTimeRange {
                start: range.start,
                end: range.end,
            });
        }
        let state = self.db_state();
        if !state.is_running() {
            return Err(QueryError::Unavailable(state));
        }
        let series = self.index.series(matchers);
        let ids: Vec<SeriesId> = series.iter().map(|s| s.id).collect();
        let labels: HashMap<LabelSet, SeriesId> = series
            .iter()
            .map(|s| (LabelSet::clone(&s.labels), s.id))
            .collect();

        let disk = self.disk.lock().unwrap();
        let mut disk_samples = disk.read(&ids, &labels, range)?;
        let mut out = Vec::with_capacity(series.len());
        for series in series {
            let mut samples = disk_samples.remove(&series.id).unwrap_or_default();
            samples.extend_from_slice(series.lock().range(range));
            out.push(SeriesResult {
                labels: LabelSet::clone(&series.labels),
                samples,
            });
        }
        Ok(out)
    }

    pub fn db_state(&self) -> DbState {
        self.db_state.load()
    }
}

struct Replay<'a> {
    index: &'a mut Index,
    buffered_samples: usize,
}

impl ReplaySink for Replay<'_> {
    fn series(&mut self, labels: LabelSet) -> SeriesId {
        self.index.encode(&labels).id
    }

    fn samples(&mut self, id: SeriesId, samples: Vec<Sample>) {
        if let Some(series) = self.index.get(id) {
            let mut series = series.lock();
            for s in samples {
                if series.append(s) {
                    self.buffered_samples += 1;
                }
            }
        }
    }
}

#[cfg(test)]
pub(crate) struct TestDb {
    db: Db,
    _dir: tempfile::TempDir, // keep in this order
}

#[cfg(test)]
impl TestDb {
    pub(crate) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db_config = DbConfig::builder(dir.path())
            .max_buffer_samples(NonZeroUsize::new(usize::MAX / 2).unwrap())
            .build()
            .unwrap();
        let db = Db::open(db_config).unwrap();
        Self { db, _dir: dir }
    }
}

#[cfg(test)]
impl std::ops::Deref for TestDb {
    type Target = Db;
    fn deref(&self) -> &Db {
        &self.db
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::Barrier;
    use std::thread;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn db_config(path: &Path, max_buffer_samples: usize) -> DbConfig {
        DbConfig::builder(path)
            .max_buffer_samples(NonZeroUsize::new(max_buffer_samples).unwrap())
            .build()
            .unwrap()
    }

    fn labels(host: &str) -> LabelSet {
        LabelSet::from_pairs([("host", host)])
    }

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path =
                std::env::temp_dir().join(format!("tsdb-test-{}-{nonce}", std::process::id()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn flushed_segments_survive_restart_and_queries_merge_with_buffer() {
        let dir = TestDir::new();
        let db = Db::open(db_config(&dir.0, 3)).unwrap();
        db.write(WriteBatch {
            series: vec![
                (
                    labels("a"),
                    vec![Sample::new(100, 1.0), Sample::new(200, 2.0)],
                ),
                (labels("b"), vec![Sample::new(150, 3.0)]),
            ],
        })
        .unwrap();
        assert!(
            db.index
                .series(&[])
                .iter()
                .all(|series| series.lock().samples().is_empty())
        );

        db.write(WriteBatch {
            series: vec![(labels("a"), vec![Sample::new(300, 4.0)])],
        })
        .unwrap();
        assert_eq!(
            db.query(&[], TimeRange::new(150, 300)).unwrap(),
            vec![
                SeriesResult {
                    labels: labels("a"),
                    samples: vec![Sample::new(200, 2.0), Sample::new(300, 4.0)],
                },
                SeriesResult {
                    labels: labels("b"),
                    samples: vec![Sample::new(150, 3.0)],
                },
            ]
        );
        drop(db); // Simulate a crash: the unflushed sample is lost.

        let db = Db::open(db_config(&dir.0, 3)).unwrap();
        db.write(WriteBatch {
            series: vec![(
                labels("a"),
                vec![Sample::new(200, 9.0), Sample::new(300, 4.0)],
            )],
        })
        .unwrap();
        db.flush().unwrap();
        drop(db);

        let db = Db::open(db_config(&dir.0, 3)).unwrap();
        assert_eq!(
            db.query(&[], TimeRange::new(0, u64::MAX)).unwrap()[0].samples,
            vec![
                Sample::new(100, 1.0),
                Sample::new(200, 2.0),
                Sample::new(300, 4.0)
            ]
        );
    }

    #[test]
    fn completed_segments_are_checked_and_temporary_files_ignored() {
        let dir = TestDir::new();
        let db = Db::open(db_config(&dir.0, 1)).unwrap();
        db.write(WriteBatch {
            series: vec![(labels("a"), vec![Sample::new(1, 1.0)])],
        })
        .unwrap();
        drop(db);
        fs::write(
            dir.0.join("segment-00000000000000000001.tmp"),
            b"unfinished",
        )
        .unwrap();
        let db = Db::open(db_config(&dir.0, 1)).unwrap();
        assert_eq!(db.query(&[], TimeRange::new(0, 1)).unwrap().len(), 1);
        drop(db);

        let segment = dir.0.join("segment-00000000000000000000.seg");
        let mut bytes = fs::read(&segment).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(segment, bytes).unwrap();
        assert!(matches!(
            Db::open(db_config(&dir.0, 1)),
            Err(DbError::Storage(StorageError::CorruptSegment(_)))
        ));
    }

    #[test]
    fn directory_is_exclusive_and_failed_flush_stops_database() {
        let dir = TestDir::new();
        let db = Db::open(db_config(&dir.0, 1)).unwrap();
        assert!(Db::open(db_config(&dir.0, 1)).is_err());

        fs::create_dir(dir.0.join("segment-00000000000000000000.tmp")).unwrap();
        // The write succeeds; the flush it triggers fails and stops the database.
        db.write(WriteBatch {
            series: vec![(labels("a"), vec![Sample::new(1, 1.0)])],
        })
        .unwrap();
        assert_eq!(db.db_state(), DbState::Failed);
        assert!(matches!(
            db.write(WriteBatch {
                series: vec![(labels("a"), vec![Sample::new(2, 1.0)])],
            }),
            Err(WriteError::Unavailable(DbState::Failed))
        ));
        assert!(matches!(
            db.query(&[], TimeRange::new(0, 1)),
            Err(QueryError::Unavailable(DbState::Failed))
        ));
        assert!(matches!(
            db.flush(),
            Err(DbError::Unavailable(DbState::Failed))
        ));
        assert!(matches!(
            db.shutdown(),
            Err(DbError::Unavailable(DbState::Failed))
        ));
    }

    #[test]
    fn shutdown_flushes_then_rejects_everything() {
        let dir = TestDir::new();
        let db = Db::open(db_config(&dir.0, 100)).unwrap();
        db.write(WriteBatch {
            series: vec![(labels("a"), vec![Sample::new(1, 1.0)])],
        })
        .unwrap();

        db.shutdown().unwrap();
        assert_eq!(db.db_state(), DbState::Stopped);
        assert_eq!(db.buffered_samples.load(Ordering::Relaxed), 0);
        assert!(matches!(
            db.write(WriteBatch {
                series: vec![(labels("a"), vec![Sample::new(2, 1.0)])],
            }),
            Err(WriteError::Unavailable(DbState::Stopped))
        ));
        assert!(matches!(
            db.query(&[], TimeRange::new(0, 2)),
            Err(QueryError::Unavailable(DbState::Stopped))
        ));
        assert!(matches!(
            db.flush(),
            Err(DbError::Unavailable(DbState::Stopped))
        ));
        assert!(matches!(
            db.shutdown(),
            Err(DbError::Unavailable(DbState::Stopped))
        ));
        drop(db);

        // The sample was in a segment, not just the WAL, before the restart.
        fs::remove_dir_all(dir.0.join("wal")).unwrap();
        let db = Db::open(db_config(&dir.0, 100)).unwrap();
        assert_eq!(
            db.query(&[], TimeRange::new(0, 2)).unwrap()[0].samples,
            vec![Sample::new(1, 1.0)]
        );
    }

    #[test]
    fn empty_writes_do_not_create_series() {
        let db = TestDb::new();
        db.write(WriteBatch { series: vec![] }).unwrap();
        db.write(WriteBatch {
            series: vec![(labels("empty"), vec![])],
        })
        .unwrap();

        assert!(
            db.query(&[], TimeRange::new(0, u64::MAX))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn empty_series_do_not_change_existing_or_mixed_batch_data() {
        let db = TestDb::new();
        let samples = vec![Sample::new(100, 1.0), Sample::new(200, 2.0)];
        db.write(WriteBatch {
            series: vec![
                (labels("empty"), vec![]),
                (labels("cpu"), samples.clone()),
                (labels("cpu"), vec![]),
            ],
        })
        .unwrap();
        db.write(WriteBatch {
            series: vec![(labels("cpu"), vec![])],
        })
        .unwrap();

        assert_eq!(
            db.query(&[], TimeRange::new(0, u64::MAX)).unwrap(),
            vec![SeriesResult {
                labels: labels("cpu"),
                samples,
            }]
        );
    }

    #[test]
    fn query_rejects_reversed_ranges_even_without_matching_series() {
        let db = TestDb::new();
        let range = TimeRange::new(200, 100);
        assert!(matches!(
            db.query(&[], range),
            Err(QueryError::InvalidTimeRange {
                start: 200,
                end: 100
            })
        ));

        db.write(WriteBatch {
            series: vec![(labels("cpu"), vec![Sample::new(100, 1.0)])],
        })
        .unwrap();
        assert!(matches!(
            db.query(&[], range),
            Err(QueryError::InvalidTimeRange {
                start: 200,
                end: 100
            })
        ));
        assert_eq!(
            db.query(&[], TimeRange::new(100, 100)).unwrap()[0].samples,
            vec![Sample::new(100, 1.0)]
        );
    }

    #[test]
    fn concurrent_flushes_keep_sample_accounting_balanced() {
        let dir = TestDir::new();
        let db = Db::open(db_config(&dir.0, 16)).unwrap();
        let start = Barrier::new(3);

        thread::scope(|scope| {
            for host in ["a", "b"] {
                let db = &db;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    for timestamp in 1..=64 {
                        db.write(WriteBatch {
                            series: vec![(labels(host), vec![Sample::new(timestamp, 1.0)])],
                        })
                        .unwrap();
                    }
                });
            }

            start.wait();
            for _ in 0..16 {
                db.flush().unwrap();
                let (active, flushing, _) = db.metric_buffer_counts();
                assert!(active <= 128);
                assert!(flushing <= 128);
                thread::yield_now();
            }
        });

        let (active, flushing, _) = db.metric_buffer_counts();
        assert_eq!(db.buffered_samples.load(Ordering::Relaxed), active);
        assert_eq!(flushing, 0);
        db.flush().unwrap();
        assert_eq!(db.metric_buffer_counts(), (0, 0, 16));
        assert_eq!(db.buffered_samples.load(Ordering::Relaxed), 0);
        let series = db.query(&[], TimeRange::new(1, 64)).unwrap();
        assert_eq!(series.iter().map(|s| s.samples.len()).sum::<usize>(), 128);
    }

    #[test]
    fn concurrent_writes_and_queries_end_in_complete_state() {
        let db = TestDb::new();
        let start = Barrier::new(3);
        let samples = vec![Sample::new(100, 1.0), Sample::new(200, 2.0)];

        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for batch in 0..256 {
                    db.write(WriteBatch {
                        series: (0..4)
                            .map(|series| (labels(&format!("{batch}-{series}")), samples.clone()))
                            .collect(),
                    })
                    .unwrap();
                    thread::yield_now();
                }
            });

            for _ in 0..2 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..256 {
                        db.query(&[], TimeRange::new(0, u64::MAX)).unwrap();
                        thread::yield_now();
                    }
                });
            }
        });

        let result = db.query(&[], TimeRange::new(0, u64::MAX)).unwrap();
        assert_eq!(result.len(), 1024);
        assert!(result.iter().all(|series| series.samples == samples));
    }
}
