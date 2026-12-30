mod config;
mod format;
mod mmap;

#[cfg(test)]
mod tests;

pub use config::{DEFAULT_SEGMENT_MMAP_CACHE_SIZE, SegmentStoreConfig, SegmentStoreConfigBuilder};

#[cfg(test)]
use std::collections::BTreeMap;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use format::{
    Block, BlockIndex, corrupt, decode_block_range, read_segment, verify_block_bytes, write_segment,
};
use mmap::Mmap;

use crate::engine::metrics::{EngineMetrics, Metric};
use crate::engine::{Index, QueryContext, QueryError, Series, StorageError};
use crate::model::{Sample, SeriesId, TimeRange};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct SegmentId(u64);

impl SegmentId {
    fn checked_next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }

    fn file_stem(self) -> String {
        format!("segment-{:020}", self.0)
    }

    fn file_name(self) -> String {
        format!("{}.seg", self.file_stem())
    }
}

struct SegmentMeta {
    path: PathBuf,
    bytes: u64,
    series_ids: Box<[SeriesId]>,
}

struct SeriesSegment {
    id: SegmentId,
    blocks: Vec<Block>,
}

struct MappedSegment {
    path: PathBuf,
    mmap: Mmap,
}

impl MappedSegment {
    fn open(path: &Path) -> Result<Self, StorageError> {
        Ok(Self {
            path: path.to_path_buf(),
            mmap: Mmap::open(path)?,
        })
    }

    fn read_block_bytes(&self, block: &Block) -> Result<&[u8], StorageError> {
        let start = usize::try_from(block.offset)
            .map_err(|_| corrupt(&self.path, "block offset overflow"))?;

        let end = start
            .checked_add(block.byte_len())
            .ok_or_else(|| corrupt(&self.path, "block length overflow"))?;

        let data = self
            .mmap
            .as_slice()
            .get(start..end)
            .ok_or_else(|| corrupt(&self.path, "unexpected end of file"))?;

        verify_block_bytes(&self.path, block, data)?;

        Ok(data)
    }
}

struct CachedMappedSegment {
    mapped_segment: Arc<MappedSegment>,
    last_tick_used: AtomicU64,
}

struct MappedSegmentsCache {
    entries: RwLock<HashMap<SegmentId, CachedMappedSegment>>,
    tick: AtomicU64,
    max_entries: NonZeroUsize,
}

impl MappedSegmentsCache {
    fn new(max_entries: NonZeroUsize) -> Self {
        Self {
            entries: RwLock::new(HashMap::with_capacity(max_entries.get())),
            tick: AtomicU64::new(0),
            max_entries,
        }
    }

    fn get_or_open(&self, id: SegmentId, path: &Path) -> Result<Arc<MappedSegment>, StorageError> {
        {
            let entries = self.entries.read().unwrap();
            if let Some(entry) = entries.get(&id) {
                let tick = self.tick.fetch_add(1, Ordering::Relaxed);
                entry.last_tick_used.store(tick, Ordering::Relaxed);
                return Ok(Arc::clone(&entry.mapped_segment));
            }
        }

        let opened = Arc::new(MappedSegment::open(path)?);

        let (result, to_drop) = {
            let mut entries = self.entries.write().unwrap();
            let tick = self.tick.fetch_add(1, Ordering::Relaxed);

            if let Some(existing) = entries.get(&id) {
                existing.last_tick_used.store(tick, Ordering::Relaxed);
                (Arc::clone(&existing.mapped_segment), Some(opened))
            } else {
                let evicted = if entries.len() >= self.max_entries.get() {
                    entries
                        .iter()
                        .min_by_key(|(_, entry)| entry.last_tick_used.load(Ordering::Relaxed))
                        .map(|(&k, _)| k)
                        .and_then(|victim| entries.remove(&victim))
                        .map(|entry| entry.mapped_segment)
                } else {
                    None
                };

                entries.insert(
                    id,
                    CachedMappedSegment {
                        mapped_segment: Arc::clone(&opened),
                        last_tick_used: AtomicU64::new(tick),
                    },
                );
                (opened, evicted)
            }
        };

        drop(to_drop);
        Ok(result)
    }

    fn remove(&self, id: SegmentId) {
        let removed = self.entries.write().unwrap().remove(&id);
        drop(removed);
    }
}

pub(crate) struct SegmentReadSession {
    mapped_segments: Vec<(SegmentId, Arc<MappedSegment>)>,
}

impl SegmentReadSession {
    pub(crate) fn new() -> Self {
        Self {
            mapped_segments: Vec::new(),
        }
    }

    fn get(&mut self, store: &SegmentStore, id: SegmentId) -> Result<&MappedSegment, StorageError> {
        match self
            .mapped_segments
            .binary_search_by_key(&id, |&(seg_id, _)| seg_id)
        {
            Ok(pos) => Ok(&self.mapped_segments[pos].1),
            Err(pos) => {
                let meta = &store.segments[&id];
                let mapped = store.mmaps_cache.get_or_open(id, &meta.path)?;

                store.metrics.add(Metric::SegmentReads, 1);

                self.mapped_segments.insert(pos, (id, mapped));

                Ok(&self.mapped_segments[pos].1)
            }
        }
    }
}

fn overlapping_segments(
    history: &[SeriesSegment],
    range: TimeRange,
) -> impl Iterator<Item = &SeriesSegment> {
    let first = history.partition_point(|entry| entry.blocks.last().unwrap().end < range.start);
    history[first..]
        .iter()
        .take_while(move |entry| entry.blocks[0].start <= range.end)
}

fn overlapping_blocks(blocks: &[Block], range: TimeRange) -> &[Block] {
    let from = blocks.partition_point(|block| block.end < range.start);
    let to = blocks.partition_point(|block| block.start <= range.end);
    if from < to { &blocks[from..to] } else { &[] }
}

type SeriesBatch = (Arc<Series>, Vec<Sample>);

#[cfg(test)]
type SeriesRead<'a> = (SeriesId, &'a [Block]);

#[cfg(test)]
type ReadPlan<'a> = BTreeMap<SegmentId, Vec<SeriesRead<'a>>>;

pub struct SegmentStore {
    dir: PathBuf,
    _lock: File,
    segments: HashMap<SegmentId, SegmentMeta>,
    // (maximum sample timestamp, segment number). Flush order can differ from sample time.
    by_max_timestamp: BTreeSet<(u64, SegmentId)>,
    pending_dir_sync: bool,
    by_series: HashMap<SeriesId, Vec<SeriesSegment>>,
    next_id: SegmentId,
    metrics: Arc<EngineMetrics>,
    mmaps_cache: MappedSegmentsCache,
}

impl SegmentStore {
    pub(crate) fn open(
        config: SegmentStoreConfig,
        index: &mut Index,
        metrics: Arc<EngineMetrics>,
    ) -> Result<(Self, HashMap<SeriesId, u64>), StorageError> {
        let lock = lock_directory(&config.dir)?;
        let files = discover_segments(&config.dir)?;
        let next_id = files
            .last()
            .map_or(Some(SegmentId(0)), |(id, _)| id.checked_next())
            .ok_or_else(|| StorageError::CorruptSegment("segment number overflow".into()))?;

        let mut store = Self {
            dir: config.dir,
            _lock: lock,
            segments: HashMap::with_capacity(files.len()),
            by_max_timestamp: BTreeSet::new(),
            pending_dir_sync: false,
            by_series: HashMap::new(),
            next_id,
            metrics,
            mmaps_cache: MappedSegmentsCache::new(config.mmap_cache_size),
        };

        let mut latest = HashMap::new();
        for (id, path) in files {
            let (blocks, bytes) = read_segment(&path, index, &mut latest)?;
            store.register_segment(id, path, blocks, bytes);
        }

        Ok((store, latest))
    }

    fn register_segment(&mut self, id: SegmentId, path: PathBuf, index: BlockIndex, bytes: u64) {
        let mut max_timestamp = 0;
        let mut series_ids = Vec::with_capacity(index.len());

        for (series_id, blocks) in index {
            max_timestamp = max_timestamp.max(blocks.last().unwrap().end);
            series_ids.push(series_id);
            self.by_series
                .entry(series_id)
                .or_default()
                .push(SeriesSegment { id, blocks });
        }

        self.by_max_timestamp.insert((max_timestamp, id));
        self.segments.insert(
            id,
            SegmentMeta {
                path,
                bytes,
                series_ids: series_ids.into_boxed_slice(),
            },
        );

        self.metrics.add(Metric::Segments, 1);
        self.metrics.add(Metric::SegmentBytes, bytes);
    }

    /// Return the series that lost their last on-disk samples in this pass.
    pub(crate) fn expire_before(&mut self, cutoff: u64) -> HashSet<SeriesId> {
        let mut removed = Vec::new();
        let mut deleted_bytes = 0;
        let mut affected = HashSet::new();

        for &(timestamp, id) in self.by_max_timestamp.range(..(cutoff, SegmentId(0))) {
            let segment = &self.segments[&id];

            if let Err(error) = fs::remove_file(&segment.path) {
                tracing::warn!(%error, path = %segment.path.display(), "retention could not delete segment");
                self.metrics.add(Metric::RetentionErrors, 1);
                continue;
            }

            deleted_bytes += segment.bytes;
            affected.extend(segment.series_ids.iter().copied());
            removed.push((timestamp, id));
        }

        let deleted = removed.len() as u64;
        if deleted > 0 {
            let mut removed_ids = Vec::with_capacity(removed.len());

            for key in removed {
                self.by_max_timestamp.remove(&key);
                self.segments.remove(&key.1);
                self.mmaps_cache.remove(key.1);
                removed_ids.push(key.1);
            }

            removed_ids.sort_unstable();

            affected.retain(|series_id| {
                let history = self.by_series.get_mut(series_id).unwrap();
                history.retain(|entry| removed_ids.binary_search(&entry.id).is_err());

                if !history.is_empty() {
                    return false;
                }

                self.by_series.remove(series_id);
                true
            });

            self.metrics
                .set(Metric::Segments, self.segments.len() as u64);
            self.metrics.subtract(Metric::SegmentBytes, deleted_bytes);
            self.metrics.add(Metric::RetentionDeletedSegments, deleted);
            self.metrics
                .add(Metric::RetentionDeletedBytes, deleted_bytes);
            self.pending_dir_sync = true;
        }

        // Retry a failed directory sync even if no more files expire next time.
        if self.pending_dir_sync {
            match File::open(&self.dir).and_then(|dir| dir.sync_all()) {
                Ok(()) => self.pending_dir_sync = false,
                Err(error) => {
                    tracing::warn!(%error, path = %self.dir.display(), "retention directory sync failed");
                    self.metrics.add(Metric::RetentionErrors, 1);
                }
            }
        }

        affected
    }

    pub fn flush(&mut self, series: &[(Arc<Series>, Vec<Sample>)]) -> Result<(), StorageError> {
        if series.is_empty() {
            return Ok(());
        }

        let entries = prepare_entries(series)?;
        let id = self.next_id;
        let (final_path, blocks, bytes_written) = self.commit_segment(&entries)?;
        self.register_segment(id, final_path, blocks, bytes_written);
        self.next_id = id
            .checked_next()
            .ok_or_else(|| StorageError::CorruptSegment("segment number overflow".into()))?;
        self.metrics.add(Metric::SegmentWrittenBytes, bytes_written);

        Ok(())
    }

    fn commit_segment(
        &self,
        entries: &[&SeriesBatch],
    ) -> Result<(PathBuf, BlockIndex, u64), StorageError> {
        let base = self.next_id.file_stem();
        let temporary = self.dir.join(format!("{base}.tmp"));
        let final_path = self.dir.join(self.next_id.file_name());

        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)?;

        let (blocks, bytes_written) = write_segment(&mut file, entries)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, &final_path)?;
        File::open(&self.dir)?.sync_all()?;

        Ok((final_path, blocks, bytes_written))
    }

    #[cfg(test)]
    fn plan_reads(
        &self,
        ids: &[SeriesId],
        range: TimeRange,
        query_context: &QueryContext,
    ) -> Result<ReadPlan<'_>, QueryError> {
        let mut reads = ReadPlan::new();
        for (step, id) in ids.iter().enumerate() {
            if step.is_multiple_of(256) {
                query_context.check_cancelled()?;
            }

            let Some(history) = self.by_series.get(id) else {
                continue;
            };

            for entry in overlapping_segments(history, range) {
                query_context.check_cancelled()?;
                let blocks = overlapping_blocks(&entry.blocks, range);
                if !blocks.is_empty() {
                    reads.entry(entry.id).or_default().push((*id, blocks));
                }
            }
        }

        Ok(reads)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    pub(crate) fn read_series_into(
        &self,
        session: &mut SegmentReadSession,
        id: SeriesId,
        range: TimeRange,
        query_context: &QueryContext,
        out: &mut Vec<Sample>,
    ) -> Result<bool, QueryError> {
        let Some(history) = self.by_series.get(&id) else {
            return Ok(false);
        };

        let mut touched_any_block = false;
        for entry in overlapping_segments(history, range) {
            query_context.check_cancelled()?;

            let blocks = overlapping_blocks(&entry.blocks, range);
            if blocks.is_empty() {
                continue;
            }

            let segment = session.get(self, entry.id)?;
            touched_any_block = true;

            for block in blocks {
                query_context.check_cancelled()?;

                let data = segment.read_block_bytes(block)?;
                self.metrics
                    .add(Metric::SegmentReadBytes, block.byte_len() as u64);
                decode_block_range(block, data, range, query_context, out)?;
            }
        }

        Ok(touched_any_block)
    }

    pub fn read(
        &self,
        ids: &[SeriesId],
        range: TimeRange,
        query_context: &QueryContext,
    ) -> Result<HashMap<SeriesId, Vec<Sample>>, QueryError> {
        let mut session = SegmentReadSession::new();
        let mut result: HashMap<SeriesId, Vec<Sample>> = HashMap::with_capacity(ids.len());
        let mut scratch = Vec::new();

        for (step, &id) in ids.iter().enumerate() {
            if step.is_multiple_of(256) {
                query_context.check_cancelled()?;
            }

            scratch.clear();
            if self.read_series_into(&mut session, id, range, query_context, &mut scratch)? {
                result.entry(id).or_default().extend_from_slice(&scratch);
            }
        }

        Ok(result)
    }
}

fn lock_directory(dir: &Path) -> Result<File, StorageError> {
    fs::create_dir_all(dir)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("LOCK"))?;
    lock.try_lock().map_err(std::io::Error::other)?;
    Ok(lock)
}

fn discover_segments(dir: &Path) -> Result<Vec<(SegmentId, PathBuf)>, StorageError> {
    let mut files = Vec::new();

    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };

        if let Some(raw_number) = name
            .strip_prefix("segment-")
            .and_then(|name| name.strip_suffix(".seg"))
        {
            let id = SegmentId(
                raw_number
                    .parse::<u64>()
                    .map_err(|_| StorageError::CorruptSegment(path.display().to_string()))?,
            );
            if name != id.file_name() {
                return Err(StorageError::CorruptSegment(path.display().to_string()));
            }
            files.push((id, path));
        }
    }

    files.sort_by_key(|(id, _)| *id);

    Ok(files)
}

fn prepare_entries(series: &[SeriesBatch]) -> Result<Vec<&SeriesBatch>, StorageError> {
    let mut entries: Vec<_> = series.iter().collect();
    entries.sort_by_key(|(series, _)| series.id);
    if entries.iter().any(|(_, samples)| samples.is_empty())
        || entries.windows(2).any(|pair| pair[0].0.id == pair[1].0.id)
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty or duplicate series in segment",
        )
        .into());
    }
    Ok(entries)
}
