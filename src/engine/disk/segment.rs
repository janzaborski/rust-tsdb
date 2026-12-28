mod format;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use format::{Block, BlockIndex, MAX_BLOCK_BYTES, read_block, read_segment, write_segment};

use crate::engine::metrics::{EngineMetrics, Metric};
use crate::engine::{Index, QueryContext, QueryError, Series, StorageError};
use crate::model::{Sample, SeriesId, TimeRange};

/// One series' time-ordered blocks in a single segment.
struct SeriesSegment {
    segment_idx: usize,
    blocks: Vec<Block>,
}

/// Matching block slices grouped by file, in segment number order.
type ReadPlan<'a> = BTreeMap<usize, Vec<(SeriesId, &'a [Block])>>;

pub struct SegmentStore {
    dir: PathBuf,
    _lock: File,
    segments: Vec<PathBuf>,
    // For each series, successive segments have strictly increasing, disjoint ranges.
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
        fs::create_dir_all(dir)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("LOCK"))?;
        lock.try_lock().map_err(std::io::Error::other)?;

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

        let next_number = files
            .last()
            .map_or(Some(0), |(number, _)| number.checked_add(1))
            .ok_or_else(|| StorageError::CorruptSegment("segment number overflow".into()))?;
        let mut store = Self {
            dir: dir.to_path_buf(),
            _lock: lock,
            segments: Vec::with_capacity(files.len()),
            by_series: HashMap::new(),
            next_number,
            metrics,
        };
        let mut latest = HashMap::new();
        for (_, path) in files {
            let (blocks, bytes) = read_segment(&path, index, &mut latest)?;
            store.register_segment(path, blocks, bytes);
        }
        Ok((store, latest))
    }

    /// Move the file's block lists into the series index in segment number order.
    fn register_segment(&mut self, path: PathBuf, index: BlockIndex, bytes: u64) {
        let segment_idx = self.segments.len();
        self.segments.push(path);
        for (id, blocks) in index {
            self.by_series.entry(id).or_default().push(SeriesSegment {
                segment_idx,
                blocks,
            });
        }
        self.metrics.add(Metric::Segments, 1);
        self.metrics.add(Metric::SegmentBytes, bytes);
    }

    pub fn flush(&mut self, series: &[(Arc<Series>, Vec<Sample>)]) -> Result<(), StorageError> {
        if series.is_empty() {
            return Ok(());
        }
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
        let number = self.next_number;
        let base = format!("segment-{number:020}");
        let temporary = self.dir.join(format!("{base}.tmp"));
        let final_path = self.dir.join(format!("{base}.seg"));
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)?;
        let (blocks, bytes_written) = write_segment(&mut file, &entries)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, &final_path)?;
        File::open(&self.dir)?.sync_all()?;

        self.register_segment(final_path, blocks, bytes_written);
        self.next_number = number
            .checked_add(1)
            .ok_or_else(|| StorageError::CorruptSegment("segment number overflow".into()))?;
        self.metrics.add(Metric::SegmentWrittenBytes, bytes_written);
        Ok(())
    }

    /// Find overlapping blocks by series, then group them by file in chronological
    /// order so each file is opened once and each series stays sorted.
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
            // Every indexed series has at least one block in the segment.
            let first =
                history.partition_point(|entry| entry.blocks.last().unwrap().end < range.start);
            for entry in &history[first..] {
                let blocks = &entry.blocks;
                if blocks[0].start > range.end {
                    break;
                }
                query_context.check_cancelled()?;
                let from = blocks.partition_point(|block| block.end < range.start);
                let to = blocks.partition_point(|block| block.start <= range.end);
                if from < to {
                    reads
                        .entry(entry.segment_idx)
                        .or_default()
                        .push((*id, &blocks[from..to]));
                }
            }
        }
        Ok(reads)
    }

    /// Read and verify only matching blocks, including both time bounds.
    pub fn read(
        &self,
        ids: &[SeriesId],
        range: TimeRange,
        query_context: &QueryContext,
    ) -> Result<HashMap<SeriesId, Vec<Sample>>, QueryError> {
        let mut result: HashMap<SeriesId, Vec<Sample>> = HashMap::new();
        let mut buffer = [0; MAX_BLOCK_BYTES];
        for (segment_idx, mut reads) in self.plan_reads(ids, range, query_context)? {
            query_context.check_cancelled()?;
            reads.sort_unstable_by_key(|(_, blocks)| blocks[0].offset);
            let path = &self.segments[segment_idx];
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
                    let data = read_block(&mut file, path, block, &mut buffer)?;
                    let bytes = size_of_val(data) as u64;
                    self.metrics.add(Metric::SegmentReadBytes, bytes);
                    position = block.offset + bytes;

                    let from = data.partition_point(|s| format::timestamp(s) < range.start);
                    let to = data.partition_point(|s| format::timestamp(s) <= range.end);
                    query_context.add_loaded_samples(to - from)?;
                    result
                        .entry(id)
                        .or_default()
                        .extend(data[from..to].iter().map(format::decode_sample));
                }
            }
        }
        Ok(result)
    }
}
