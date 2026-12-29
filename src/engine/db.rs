use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use crate::engine::disk::segment::SegmentStore;
use crate::engine::disk::wal::{AppendError, Durability, Lsn, ReplaySink, Wal, WalWriter};
use crate::engine::metrics::{EngineMetrics, Metric, Snapshot, unix_millis};
use crate::engine::segment_flusher::SegmentFlusher;
use crate::engine::state::{DbStateManager, Read, Write};
use crate::engine::{
    DbConfig, DbError, DbState, Index, QueryContext, QueryError, Series, SharedIndex, StorageError,
    WriteError,
};
use crate::model::{LabelSet, Matcher, Sample, SeriesId, TimeRange};

const RETENTION_INTERVAL: Duration = Duration::from_secs(5 * 60);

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

pub(crate) struct DbShared {
    index: SharedIndex,
    generation: RwLock<u64>,
    disk: RwLock<SegmentStore>,
    wal: Wal,
    wal_writer: WalWriter,
    buffered_samples: AtomicUsize,
    active_samples: AtomicUsize,
    flushing_samples: AtomicUsize,
    pub(crate) metrics: Arc<EngineMetrics>,
    buffer_flush_threshold_samples: usize,
    db_state: DbStateManager,
    durability: Durability,
    max_buffer_samples: usize,
    retention_ms: Option<u64>,
}

pub struct Db {
    segment_flusher: SegmentFlusher,
    shared: Arc<DbShared>,
}

impl Db {
    pub fn open(db_config: DbConfig) -> Result<Self, DbError> {
        let DbConfig {
            data_dir,
            wal_config,
            buffer_flush_threshold_samples,
            durability,
            segment_flush_interval,
            retention,
            max_buffer_samples,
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

        let wal = Wal::open_with_metrics(wal_config, Arc::clone(&metrics), &mut replay)?;

        metrics.set(Metric::ReplaySamples, replay.buffered_samples as u64);
        metrics.set(
            Metric::ReplayTruncated,
            wal.recovery()
                .truncated
                .map_or(0, |tail| tail.dropped_bytes),
        );

        let active_samples = AtomicUsize::new(replay.buffered_samples);
        let buffered_samples = AtomicUsize::new(replay.buffered_samples);
        let replayed_end_lsn = (wal.recovery().segments > 0).then_some(wal.recovery().end_lsn);
        let wal_writer = wal.writer();
        let index = SharedIndex::from(index);

        let db_shared = DbShared {
            index,
            generation: RwLock::new(1),
            buffered_samples,
            active_samples,
            flushing_samples: AtomicUsize::new(0),
            metrics,
            buffer_flush_threshold_samples: buffer_flush_threshold_samples.get(),
            db_state: DbStateManager::new(),
            disk: RwLock::new(disk),
            wal,
            wal_writer,
            durability,
            max_buffer_samples: max_buffer_samples.get(),
            retention_ms: retention.map(|duration| {
                u64::try_from(duration.as_millis()).expect("validated by DbConfigBuilder")
            }),
        };

        if let Some(last_lsn) = replayed_end_lsn {
            db_shared.flush()?;
            db_shared.wal.prune_through(last_lsn);
        }

        db_shared.expire_segments()?;
        let shared = Arc::new(db_shared);

        let segment_flusher = SegmentFlusher::spawn(
            Arc::clone(&shared),
            segment_flush_interval,
            retention.map(|_| RETENTION_INTERVAL),
        )
        .map_err(StorageError::Io)?;

        Ok(Self {
            shared,
            segment_flusher,
        })
    }

    pub fn write(&self, batch: WriteBatch) -> Result<Lsn, WriteError> {
        let result = self.shared.write(batch);

        if result.is_ok() && self.shared.buffer_is_full() {
            self.segment_flusher.wake();
        }

        result
    }

    pub async fn wait(&self, lsn: Lsn) {
        self.shared.wait(lsn).await;
    }

    pub fn query(
        &self,
        matchers: &[Matcher],
        range: TimeRange,
        query_context: &QueryContext,
    ) -> Result<Vec<SeriesResult>, QueryError> {
        self.shared.query(matchers, range, query_context)
    }

    pub fn flush(&self) -> Result<(), DbError> {
        self.shared.flush()
    }

    pub fn shutdown(&self) -> Result<(), DbError> {
        let result = self.shared.shutdown();

        self.segment_flusher.stop();

        result
    }

    pub fn db_state(&self) -> DbState {
        self.shared.db_state()
    }

    pub fn is_running(&self) -> bool {
        self.shared.is_running()
    }

    pub(crate) fn metrics(&self) -> &EngineMetrics {
        &self.shared.metrics
    }

    pub(crate) fn metric_snapshot(&self) -> Snapshot {
        self.shared.metric_snapshot()
    }

    pub(crate) fn catalog(&self, label: Option<&str>) -> Vec<String> {
        self.shared.catalog(label)
    }

    pub(crate) fn series_labels(&self, matchers: &[Matcher]) -> Vec<Arc<LabelSet>> {
        self.shared.series_labels(matchers)
    }
}

impl DbShared {
    fn write(&self, batch: WriteBatch) -> Result<Lsn, WriteError> {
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
        let generation = self.db_state.lock_if_running(Read(&self.generation))?;

        let buffered_samples = self.buffered_samples.load(Ordering::Relaxed);

        if buffered_samples >= self.max_buffer_samples {
            return Err(WriteError::Overloaded {
                buffered_samples,
                max_buffer_samples: self.max_buffer_samples,
            });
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

            self.active_samples.fetch_add(added, Ordering::Relaxed);
            self.buffered_samples.fetch_add(added, Ordering::Relaxed);
            accepted += added;
        }

        drop(generation);

        self.metrics.add(Metric::Accepted, accepted as u64);
        self.metrics.add(Metric::Duplicate, duplicate);
        self.metrics.add(Metric::OutOfOrder, out_of_order);

        Ok(lsn)
    }

    async fn wait(&self, lsn: Lsn) {
        if self.durability != Durability::None {
            let started = Instant::now();

            self.wal_writer.wait(lsn, self.durability).await;

            self.metrics.time(Metric::WaitTime, started.elapsed());
            self.metrics.add(Metric::Waits, 1);
        }
    }

    pub(crate) fn is_running(&self) -> bool {
        self.db_state().is_running()
    }

    /// Stops accepting writes and queries, then flushes everything buffered.
    fn shutdown(&self) -> Result<(), DbError> {
        let mut disk = self.db_state.lock_if_running(Write(&self.disk))?;
        self.db_state.stop()?;
        self.flush_locked(&mut disk)
    }

    fn retention_cutoff(&self) -> Option<u64> {
        self.retention_ms
            .map(|age| unix_millis().saturating_sub(age))
    }

    pub(crate) fn expire_segments(&self) -> Result<(), DbState> {
        if let Some(cutoff) = self.retention_cutoff() {
            let mut disk = self.db_state.lock_if_running(Write(&self.disk))?;
            let candidates = disk.expire_before(cutoff);
            if !candidates.is_empty() {
                // Writers hold a generation read lock from lookup through append.
                // Keep the disk locked so a flush cannot move buffered samples in between.
                let _generation = self.generation.write().unwrap();
                self.index.remove_unbuffered(candidates);
            }
        }
        Ok(())
    }

    pub(crate) fn flush(&self) -> Result<(), DbError> {
        self.flush_if_at_least(1)
    }

    fn flush_if_at_least(&self, min: usize) -> Result<(), DbError> {
        let mut disk = self.db_state.lock_if_running(Write(&self.disk))?;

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
        let flushed_lsn = {
            let mut generation = self.generation.write().unwrap();

            let flushed_lsn = self.wal.current_lsn();
            *generation += 1;

            flushed_lsn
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
            let _ = self.db_state.fail();
            return Err(e.into());
        }

        self.buffered_samples.fetch_sub(taken, Ordering::Relaxed);
        self.metrics.add(Metric::Flushed, taken as u64);

        self.wal.prune_through(flushed_lsn);

        Ok(())
    }

    pub(crate) fn metric_index_counts(&self) -> (usize, usize) {
        self.index.metric_counts()
    }

    pub(crate) fn metric_buffer_counts(&self) -> (usize, usize, usize, usize) {
        (
            self.active_samples.load(Ordering::Relaxed),
            self.flushing_samples.load(Ordering::Relaxed),
            self.buffer_flush_threshold_samples,
            self.max_buffer_samples,
        )
    }

    pub(crate) fn metric_wal_progress(&self) -> (usize, u64, u64, usize) {
        self.wal_writer.metric_progress()
    }

    fn catalog(&self, label: Option<&str>) -> Vec<String> {
        self.index.catalog(label)
    }

    fn series_labels(&self, matchers: &[Matcher]) -> Vec<Arc<LabelSet>> {
        self.index
            .series(matchers)
            .into_iter()
            .map(|series| Arc::clone(&series.labels))
            .collect()
    }

    fn query(
        &self,
        matchers: &[Matcher],
        range: TimeRange,
        query_context: &QueryContext,
    ) -> Result<Vec<SeriesResult>, QueryError> {
        let started = Instant::now();

        let result = self.query_range(matchers, range, query_context, self.retention_cutoff());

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
        mut range: TimeRange,
        query_context: &QueryContext,
        cutoff: Option<u64>,
    ) -> Result<Vec<SeriesResult>, QueryError> {
        if range.start > range.end {
            return Err(QueryError::InvalidTimeRange {
                start: range.start,
                end: range.end,
            });
        }

        let disk = self.db_state.lock_if_running(Read(&self.disk))?;
        if let Some(cutoff) = cutoff {
            if range.end < cutoff {
                query_context.check_cancelled()?;
                return Ok(Vec::new());
            }
            range.start = range.start.max(cutoff);
        }

        let series = self.index.series(matchers);
        let ids: Vec<SeriesId> = series.iter().map(|s| s.id).collect();
        let mut disk_samples = disk.read(&ids, range, query_context)?;
        let mut out = Vec::with_capacity(series.len());

        for (step_idx, series) in series.into_iter().enumerate() {
            if step_idx.is_multiple_of(256) {
                query_context.check_cancelled()?;
            }

            let mut samples = disk_samples.remove(&series.id).unwrap_or_default();

            {
                let state = series.lock();
                let buffered = state.range(range);
                query_context.add_loaded_samples(buffered.len())?;
                samples.extend_from_slice(buffered);
            }

            out.push(SeriesResult {
                labels: LabelSet::clone(&series.labels),
                samples,
            });
        }

        Ok(out)
    }

    fn db_state(&self) -> DbState {
        self.db_state.get_state()
    }

    pub(crate) fn buffer_is_full(&self) -> bool {
        self.buffered_samples.load(Ordering::Relaxed) >= self.buffer_flush_threshold_samples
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
        use std::time::Duration;

        let never_flush = std::num::NonZeroUsize::new(usize::MAX / 2).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let db_config = DbConfig::builder(dir.path())
            .buffer_flush_threshold_samples(never_flush)
            .max_buffer_samples(never_flush)
            .segment_flush_interval(Duration::ZERO)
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
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::engine::DEFAULT_MAX_BUFFER_SAMPLES;

    /// Waits for something the background flusher does, failing after a few seconds.
    /// Writes no longer flush themselves, so their effects are only eventual.
    fn eventually(what: &str, condition: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !condition() {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn db_config(path: &Path, buffer_flush_threshold_samples: usize) -> DbConfig {
        DbConfig::builder(path)
            .buffer_flush_threshold_samples(
                std::num::NonZeroUsize::new(buffer_flush_threshold_samples).unwrap(),
            )
            .build()
            .unwrap()
    }

    fn labels(host: &str) -> LabelSet {
        LabelSet::from_pairs([("host", host)]).unwrap()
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
        eventually("the flusher to empty memory", || {
            db.shared
                .index
                .series(&[])
                .iter()
                .all(|series| series.lock().samples().is_empty())
        });

        db.write(WriteBatch {
            series: vec![(labels("a"), vec![Sample::new(300, 4.0)])],
        })
        .unwrap();
        assert_eq!(
            db.query(&[], TimeRange::new(150, 300), &QueryContext::unlimited())
                .unwrap(),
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
        drop(db); // Closing the WAL writes queued records before reopening.

        let db = Db::open(db_config(&dir.0, 3)).unwrap();
        assert_eq!(
            db.query(&[], TimeRange::new(300, 300), &QueryContext::unlimited())
                .unwrap(),
            vec![
                SeriesResult {
                    labels: labels("a"),
                    samples: vec![Sample::new(300, 4.0)],
                },
                SeriesResult {
                    labels: labels("b"),
                    samples: vec![],
                },
            ]
        );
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
            db.query(&[], TimeRange::new(0, u64::MAX), &QueryContext::unlimited())
                .unwrap()[0]
                .samples,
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
        assert_eq!(
            db.query(&[], TimeRange::new(0, 1), &QueryContext::unlimited())
                .unwrap()
                .len(),
            1
        );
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
        // The write succeeds; the background flush it triggers fails and stops the database.
        db.write(WriteBatch {
            series: vec![(labels("a"), vec![Sample::new(1, 1.0)])],
        })
        .unwrap();
        eventually("the failed flush", || db.db_state() == DbState::Failed);
        assert!(matches!(
            db.write(WriteBatch {
                series: vec![(labels("a"), vec![Sample::new(2, 1.0)])],
            }),
            Err(WriteError::Unavailable(DbState::Failed))
        ));
        assert!(matches!(
            db.query(&[], TimeRange::new(0, 1), &QueryContext::unlimited()),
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
        assert_eq!(db.shared.buffered_samples.load(Ordering::Relaxed), 0);
        assert!(matches!(
            db.write(WriteBatch {
                series: vec![(labels("a"), vec![Sample::new(2, 1.0)])],
            }),
            Err(WriteError::Unavailable(DbState::Stopped))
        ));
        assert!(matches!(
            db.query(&[], TimeRange::new(0, 2), &QueryContext::unlimited()),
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
            db.query(&[], TimeRange::new(0, 2), &QueryContext::unlimited())
                .unwrap()[0]
                .samples,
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
            db.query(&[], TimeRange::new(0, u64::MAX), &QueryContext::unlimited())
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
            db.query(&[], TimeRange::new(0, u64::MAX), &QueryContext::unlimited())
                .unwrap(),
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
            db.query(&[], range, &QueryContext::unlimited()),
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
            db.query(&[], range, &QueryContext::unlimited()),
            Err(QueryError::InvalidTimeRange {
                start: 200,
                end: 100
            })
        ));
        assert_eq!(
            db.query(&[], TimeRange::new(100, 100), &QueryContext::unlimited())
                .unwrap()[0]
                .samples,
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
                let (active, flushing, _, _) = db.shared.metric_buffer_counts();
                assert!(active <= 128);
                assert!(flushing <= 128);
                thread::yield_now();
            }
        });
        // The background flusher may still hold a wake-up from the writes; stop it so
        // the counts below are not changing under the assertions.
        db.segment_flusher.stop();

        let (active, flushing, _, _) = db.shared.metric_buffer_counts();
        assert_eq!(db.shared.buffered_samples.load(Ordering::Relaxed), active);
        assert_eq!(flushing, 0);
        db.flush().unwrap();
        assert_eq!(
            db.shared.metric_buffer_counts(),
            (0, 0, 16, DEFAULT_MAX_BUFFER_SAMPLES.get())
        );
        assert_eq!(db.shared.buffered_samples.load(Ordering::Relaxed), 0);
        let series = db
            .query(&[], TimeRange::new(1, 64), &QueryContext::unlimited())
            .unwrap();
        assert_eq!(series.iter().map(|s| s.samples.len()).sum::<usize>(), 128);
    }

    #[test]
    fn retention_clips_disk_and_buffer_before_charging_the_sample_limit() {
        use crate::engine::QueryCancellation;
        let db = TestDb::new();
        let write = |times: &[u64]| {
            db.write(WriteBatch {
                series: ["a", "b"]
                    .map(|host| {
                        (
                            labels(host),
                            times.iter().map(|&t| Sample::new(t, 1.0)).collect(),
                        )
                    })
                    .into(),
            })
            .unwrap();
        };
        write(&[99, 100, 101]);
        db.flush().unwrap();
        write(&[102, 103, 104]);
        let read = |cutoff, end, limit| {
            let ctx = QueryContext::new(
                QueryCancellation::new(Arc::default(), Arc::default()),
                limit,
            );
            db.shared
                .query_range(&[], TimeRange::new(0, end), &ctx, Some(cutoff))
                .unwrap()
        };
        assert!(read(100, 99, 0).is_empty());
        for (cutoff, end, expected) in [
            (100, 104, vec![100, 101, 102, 103, 104]),
            (103, 104, vec![103, 104]),
            (100, 100, vec![100]),
        ] {
            let rows = read(cutoff, end, 2 * expected.len());
            assert_eq!(rows.len(), 2);
            for row in rows {
                assert_eq!(
                    row.samples.iter().map(|s| s.timestamp).collect::<Vec<_>>(),
                    expected
                );
            }
        }
    }

    #[test]
    fn retention_reclaims_series_across_repeated_label_churn() {
        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::builder(dir.path())
            .retention(Duration::from_secs(60))
            .segment_flush_interval(Duration::ZERO)
            .build()
            .unwrap();
        let db = Db::open(config).unwrap();
        db.write(WriteBatch {
            series: vec![(labels("live"), vec![Sample::new(unix_millis(), 1.0)])],
        })
        .unwrap();
        db.flush().unwrap();

        for batch in 0..8 {
            let series = (0..32)
                .map(|i| (labels(&format!("{batch}-{i}")), vec![Sample::new(1, 1.0)]))
                .collect();
            db.write(WriteBatch { series }).unwrap();
            db.flush().unwrap();
            db.shared.expire_segments().unwrap();
            assert_eq!(db.shared.metric_index_counts(), (1, 0));
            assert_eq!(db.catalog(Some("host")), ["live"]);
            assert_eq!(db.series_labels(&[]).len(), 1);
        }
    }

    #[test]
    fn retention_preserves_buffered_and_concurrent_writes_through_restart() {
        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::builder(dir.path())
            .retention(Duration::from_secs(60))
            .segment_flush_interval(Duration::ZERO)
            .build()
            .unwrap();
        let db = Db::open(config.clone()).unwrap();
        let write = |host, sample| {
            db.write(WriteBatch {
                series: vec![(labels(host), vec![sample])],
            })
            .unwrap();
        };
        write("buffered", Sample::new(1, 1.0));
        write("concurrent", Sample::new(1, 1.0));
        db.flush().unwrap();

        let fresh = Sample::new(unix_millis(), 2.0);
        write("buffered", fresh);
        let start = Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                write("concurrent", fresh);
            });
            start.wait();
            db.shared.expire_segments().unwrap();
        });

        let check = |db: &Db| {
            let rows = db
                .query(&[], TimeRange::new(0, u64::MAX), &QueryContext::unlimited())
                .unwrap();
            assert_eq!(rows.len(), 2);
            for row in rows {
                assert_eq!(row.samples, [fresh]);
            }
        };
        check(&db);
        db.flush().unwrap();
        drop(db);
        let db = Db::open(config).unwrap();
        check(&db);
    }

    #[test]
    fn retention_runs_with_an_empty_buffer_and_periodic_flush_disabled() {
        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::builder(dir.path())
            .retention(Duration::from_secs(60))
            .segment_flush_interval(Duration::ZERO)
            .build()
            .unwrap();
        let db = Db::open(config).unwrap();
        db.segment_flusher.stop();
        db.write(WriteBatch {
            series: vec![(labels("a"), vec![Sample::new(1, 1.0)])],
        })
        .unwrap();
        db.flush().unwrap();
        let worker = SegmentFlusher::spawn(
            Arc::clone(&db.shared),
            Duration::ZERO,
            Some(Duration::from_millis(5)),
        )
        .unwrap();
        eventually("retention with an empty buffer", || {
            db.metric_snapshot()[Metric::Segments as usize] == Some(0.0)
        });
        worker.stop();
        assert_eq!(db.metric_snapshot()[Metric::Flushes as usize], Some(1.0));
    }

    #[test]
    fn retention_cleanup_serializes_with_reads_and_updates_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::builder(dir.path())
            .retention(Duration::from_secs(60))
            .segment_flush_interval(Duration::ZERO)
            .build()
            .unwrap();
        let db = Db::open(config).unwrap();
        let write_segment = |t| {
            db.write(WriteBatch {
                series: vec![(labels("a"), vec![Sample::new(t, 1.0)])],
            })
            .unwrap();
            db.flush().unwrap();
        };
        write_segment(10);
        write_segment(20);
        let expired_bytes = db.metric_snapshot()[Metric::SegmentBytes as usize].unwrap();
        write_segment(unix_millis());
        let kept_bytes =
            db.metric_snapshot()[Metric::SegmentBytes as usize].unwrap() - expired_bytes;
        let start = Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for _ in 0..64 {
                    let result = db
                        .query(&[], TimeRange::new(0, u64::MAX), &QueryContext::unlimited())
                        .unwrap();
                    assert_eq!(result[0].samples.len(), 1);
                }
            });
            start.wait();
            db.shared.expire_segments().unwrap();
        });
        let metrics = db.metric_snapshot();
        assert_eq!(metrics[Metric::Segments as usize], Some(1.0));
        assert_eq!(
            metrics[Metric::RetentionDeletedSegments as usize],
            Some(2.0)
        );
        assert_eq!(metrics[Metric::SegmentBytes as usize], Some(kept_bytes));
        assert_eq!(
            metrics[Metric::RetentionDeletedBytes as usize],
            Some(expired_bytes)
        );
        assert_eq!(metrics[Metric::RetentionErrors as usize], Some(0.0));
        db.shutdown().unwrap();
        assert!(db.shared.expire_segments().is_err());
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
                        db.query(&[], TimeRange::new(0, u64::MAX), &QueryContext::unlimited())
                            .unwrap();
                        thread::yield_now();
                    }
                });
            }
        });

        let result = db
            .query(&[], TimeRange::new(0, u64::MAX), &QueryContext::unlimited())
            .unwrap();
        assert_eq!(result.len(), 1024);
        assert!(result.iter().all(|series| series.samples == samples));
    }
}
