mod format;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use format::{
    Block, BlockIndex, MAX_BLOCK_BYTES, read_block, read_segment, samples_in_range, write_segment,
};

use crate::engine::metrics::{EngineMetrics, Metric};
use crate::engine::{Index, QueryContext, QueryError, Series, StorageError};
use crate::model::{Sample, SeriesId, TimeRange};

struct SegmentMeta {
    path: PathBuf,
    bytes: u64,
    series_ids: Box<[SeriesId]>,
}

struct SeriesSegment {
    segment_number: u64,
    blocks: Vec<Block>,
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
type SeriesRead<'a> = (SeriesId, &'a [Block]);

type ReadPlan<'a> = BTreeMap<u64, Vec<SeriesRead<'a>>>;

pub struct SegmentStore {
    dir: PathBuf,
    _lock: File,
    segments: HashMap<u64, SegmentMeta>,
    // (maximum sample timestamp, segment number). Flush order can differ from sample time.
    by_max_timestamp: BTreeSet<(u64, u64)>,
    pending_dir_sync: bool,
    by_series: HashMap<SeriesId, Vec<SeriesSegment>>,
    next_number: u64,
    metrics: Arc<EngineMetrics>,
}

impl SegmentStore {
    pub(crate) fn open(
        dir: &Path,
        index: &mut Index,
        metrics: Arc<EngineMetrics>,
    ) -> Result<(Self, HashMap<SeriesId, u64>), StorageError> {
        let lock = lock_directory(dir)?;
        let files = discover_segments(dir)?;
        let next_number = files
            .last()
            .map_or(Some(0), |(number, _)| number.checked_add(1))
            .ok_or_else(|| StorageError::CorruptSegment("segment number overflow".into()))?;
        let mut store = Self {
            dir: dir.to_path_buf(),
            _lock: lock,
            segments: HashMap::with_capacity(files.len()),
            by_max_timestamp: BTreeSet::new(),
            pending_dir_sync: false,
            by_series: HashMap::new(),
            next_number,
            metrics,
        };
        let mut latest = HashMap::new();
        for (number, path) in files {
            let (blocks, bytes) = read_segment(&path, index, &mut latest)?;
            store.register_segment(number, path, blocks, bytes);
        }
        Ok((store, latest))
    }

    fn register_segment(&mut self, number: u64, path: PathBuf, index: BlockIndex, bytes: u64) {
        let mut max_timestamp = 0;
        let mut series_ids = Vec::with_capacity(index.len());
        for (id, blocks) in index {
            max_timestamp = max_timestamp.max(blocks.last().unwrap().end);
            series_ids.push(id);
            self.by_series.entry(id).or_default().push(SeriesSegment {
                segment_number: number,
                blocks,
            });
        }
        self.by_max_timestamp.insert((max_timestamp, number));
        self.segments.insert(
            number,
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
        for &(timestamp, number) in self.by_max_timestamp.range(..(cutoff, 0)) {
            let segment = &self.segments[&number];
            if let Err(error) = fs::remove_file(&segment.path) {
                tracing::warn!(%error, path = %segment.path.display(), "retention could not delete segment");
                self.metrics.add(Metric::RetentionErrors, 1);
                continue;
            }
            deleted_bytes += segment.bytes;
            affected.extend(segment.series_ids.iter().copied());
            removed.push((timestamp, number));
        }

        let deleted = removed.len() as u64;
        if deleted > 0 {
            for key in removed {
                self.by_max_timestamp.remove(&key);
                self.segments.remove(&key.1);
            }
            affected.retain(|id| {
                let history = self.by_series.get_mut(id).unwrap();
                history.retain(|entry| self.segments.contains_key(&entry.segment_number));
                if !history.is_empty() {
                    return false;
                }
                self.by_series.remove(id);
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
        let number = self.next_number;
        let (final_path, blocks, bytes_written) = self.commit_segment(&entries)?;
        self.register_segment(number, final_path, blocks, bytes_written);
        self.next_number = number
            .checked_add(1)
            .ok_or_else(|| StorageError::CorruptSegment("segment number overflow".into()))?;
        self.metrics.add(Metric::SegmentWrittenBytes, bytes_written);
        Ok(())
    }

    fn commit_segment(
        &self,
        entries: &[&SeriesBatch],
    ) -> Result<(PathBuf, BlockIndex, u64), StorageError> {
        let base = format!("segment-{:020}", self.next_number);
        let temporary = self.dir.join(format!("{base}.tmp"));
        let final_path = self.dir.join(format!("{base}.seg"));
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
                    reads
                        .entry(entry.segment_number)
                        .or_default()
                        .push((*id, blocks));
                }
            }
        }
        Ok(reads)
    }

    pub fn read(
        &self,
        ids: &[SeriesId],
        range: TimeRange,
        query_context: &QueryContext,
    ) -> Result<HashMap<SeriesId, Vec<Sample>>, QueryError> {
        let mut result: HashMap<SeriesId, Vec<Sample>> = HashMap::new();
        let mut buffer = [0; MAX_BLOCK_BYTES];
        for (number, reads) in self.plan_reads(ids, range, query_context)? {
            query_context.check_cancelled()?;
            self.read_from_segment(
                &self.segments[&number].path,
                reads,
                range,
                query_context,
                &mut buffer,
                &mut result,
            )?;
        }
        Ok(result)
    }

    fn read_from_segment(
        &self,
        path: &Path,
        mut reads: Vec<SeriesRead<'_>>,
        range: TimeRange,
        query_context: &QueryContext,
        buffer: &mut [u8; MAX_BLOCK_BYTES],
        result: &mut HashMap<SeriesId, Vec<Sample>>,
    ) -> Result<(), QueryError> {
        reads.sort_unstable_by_key(|(_, blocks)| blocks[0].offset);
        let mut file = File::open(path).map_err(StorageError::from)?;
        self.metrics.add(Metric::SegmentReads, 1);
        let mut position = 0;
        for (id, blocks) in reads {
            for block in blocks {
                query_context.check_cancelled()?;
                if position != block.offset {
                    file.seek(SeekFrom::Start(block.offset))
                        .map_err(StorageError::from)?;
                }
                let data = read_block(&mut file, path, block, buffer)?;
                let bytes = size_of_val(data) as u64;
                self.metrics.add(Metric::SegmentReadBytes, bytes);
                position = block.offset + bytes;

                let samples = samples_in_range(data, range);
                query_context.add_loaded_samples(samples.len())?;
                result
                    .entry(id)
                    .or_default()
                    .extend(samples.iter().map(format::decode_sample));
            }
        }
        Ok(())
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

fn discover_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>, StorageError> {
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
            let number = raw_number
                .parse::<u64>()
                .map_err(|_| StorageError::CorruptSegment(path.display().to_string()))?;
            if name != format!("segment-{number:020}.seg") {
                return Err(StorageError::CorruptSegment(path.display().to_string()));
            }
            files.push((number, path));
        }
    }
    files.sort_by_key(|(number, _)| *number);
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
