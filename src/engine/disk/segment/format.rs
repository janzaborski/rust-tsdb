use super::SeriesBatch;
use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::engine::disk::wal::CodecError;
use crate::engine::disk::wal::format::codec::{
    Reader, decode_labels, encode_labels, encoded_label_len,
};
use crate::engine::{Index, QueryContext, QueryError, StorageError};
use crate::model::{LabelSet, Sample, SeriesId, TimeRange};

const MAGIC: &[u8; 8] = b"tsdb67\0\0";
const VERSION: u32 = 1;
const HEADER_LEN: usize = 28;
const HEADER_PREFIX_LEN: usize = HEADER_LEN - size_of::<u32>();
// Bound the directory allocation before we can verify its checksum.
const MAX_DIRECTORY_BYTES: usize = 128 * 1024 * 1024;
const DESCRIPTOR_LEN: usize = 32;
const MAX_SAMPLES: usize = 1024;
const SAMPLE_BYTES: usize = 16;
const MAX_BLOCK_BYTES: usize = MAX_SAMPLES * SAMPLE_BYTES;

pub(super) type BlockIndex = HashMap<SeriesId, Vec<Block>>;

pub(super) struct Block {
    pub start: u64,
    pub end: u64,
    pub offset: u64,
    count: u32,
    checksum: u32,
}

impl Block {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.start.to_le_bytes());
        out.extend_from_slice(&self.end.to_le_bytes());
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.count.to_le_bytes());
        out.extend_from_slice(&self.checksum.to_le_bytes());
    }

    fn decode(reader: &mut Reader) -> Result<Self, CodecError> {
        Ok(Self {
            start: reader.read_u64()?,
            end: reader.read_u64()?,
            offset: reader.read_u64()?,
            count: reader.read_u32()?,
            checksum: reader.read_u32()?,
        })
    }

    pub(super) fn byte_len(&self) -> usize {
        self.count as usize * SAMPLE_BYTES
    }
}

fn metadata_crc(prefix: &[u8], directory: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(prefix);
    hasher.update(directory);
    hasher.finalize()
}

pub(super) fn write_segment(
    file: &mut File,
    entries: &[&SeriesBatch],
) -> io::Result<(BlockIndex, u64)> {
    let directory_len = directory_size(entries)?;
    let mut writer = SegmentWriter::new(file, directory_len)?;
    let mut index = BlockIndex::with_capacity(entries.len());
    for (series, samples) in entries {
        let blocks = writer.write_series(&series.labels, samples)?;
        index.insert(series.id, blocks);
    }
    let bytes = writer.finish(entries.len(), directory_len)?;
    Ok((index, bytes))
}

fn directory_size(entries: &[&SeriesBatch]) -> io::Result<usize> {
    let mut len = 0usize;
    for (series, samples) in entries {
        let descriptors = samples.len().div_ceil(MAX_SAMPLES) * DESCRIPTOR_LEN;
        len = len
            .saturating_add(encoded_label_len(&series.labels))
            .saturating_add(size_of::<u32>() + descriptors);
        if len > MAX_DIRECTORY_BYTES {
            return Err(io::Error::other("segment directory too large"));
        }
    }
    Ok(len)
}

struct SegmentWriter<'a> {
    file: BufWriter<&'a mut File>,
    offset: u64,
    directory: Vec<u8>,
    buffer: Vec<u8>,
}

impl<'a> SegmentWriter<'a> {
    fn new(file: &'a mut File, directory_len: usize) -> io::Result<Self> {
        let offset = (HEADER_LEN + directory_len) as u64;
        let mut file = BufWriter::with_capacity(64 * 1024, file);
        file.seek(SeekFrom::Start(offset))?;
        Ok(Self {
            file,
            offset,
            directory: Vec::with_capacity(directory_len),
            buffer: Vec::with_capacity(MAX_BLOCK_BYTES),
        })
    }

    fn write_series(&mut self, labels: &LabelSet, samples: &[Sample]) -> io::Result<Vec<Block>> {
        encode_labels(labels, &mut self.directory);
        let count = u32::try_from(samples.len().div_ceil(MAX_SAMPLES))
            .map_err(|_| io::Error::other("too many blocks in series"))?;
        self.directory.extend_from_slice(&count.to_le_bytes());
        let mut blocks = Vec::with_capacity(count as usize);
        for chunk in samples.chunks(MAX_SAMPLES) {
            blocks.push(self.write_block(chunk)?);
        }
        Ok(blocks)
    }

    fn write_block(&mut self, chunk: &[Sample]) -> io::Result<Block> {
        self.buffer.clear();
        for sample in chunk {
            self.buffer
                .extend_from_slice(&sample.timestamp.to_le_bytes());
            self.buffer
                .extend_from_slice(&sample.value.to_bits().to_le_bytes());
        }
        let block = Block {
            start: chunk[0].timestamp,
            end: chunk[chunk.len() - 1].timestamp,
            offset: self.offset,
            count: chunk.len() as u32,
            checksum: crc32fast::hash(&self.buffer),
        };
        block.encode(&mut self.directory);
        self.file.write_all(&self.buffer)?;
        self.offset += self.buffer.len() as u64;
        Ok(block)
    }

    fn finish(mut self, series_count: usize, directory_len: usize) -> io::Result<u64> {
        if self.directory.len() != directory_len {
            return Err(io::Error::other("segment directory length mismatch"));
        }
        let count = u32::try_from(series_count).map_err(|_| io::Error::other("too many series"))?;
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend_from_slice(MAGIC);
        header.extend_from_slice(&VERSION.to_le_bytes());
        header.extend_from_slice(&count.to_le_bytes());
        header.extend_from_slice(&(directory_len as u64).to_le_bytes());
        header.extend_from_slice(&metadata_crc(&header, &self.directory).to_le_bytes());
        self.file.rewind()?;
        self.file.write_all(&header)?;
        self.file.write_all(&self.directory)?;
        self.file.flush()?;
        Ok(self.offset)
    }
}

pub(super) fn corrupt(path: &Path, reason: impl std::fmt::Display) -> StorageError {
    StorageError::CorruptSegment(format!("{}: {reason}", path.display()))
}

fn read_exact(reader: &mut impl Read, path: &Path, data: &mut [u8]) -> Result<(), StorageError> {
    reader.read_exact(data).map_err(|e| match e.kind() {
        io::ErrorKind::UnexpectedEof => corrupt(path, "unexpected end of file"),
        _ => e.into(),
    })
}

struct Header {
    series_count: u32,
    directory_len: usize,
    checksum: u32,
}

impl Header {
    fn decode(header: &[u8; HEADER_LEN], path: &Path, file_len: u64) -> Result<Self, StorageError> {
        if &header[..8] != MAGIC {
            return Err(corrupt(path, "invalid signature"));
        }
        let version = u32::from_le_bytes(header[8..12].try_into().unwrap());
        if version != VERSION {
            return Err(corrupt(path, format!("unsupported version {version}")));
        }
        let count = u32::from_le_bytes(header[12..16].try_into().unwrap());
        let len = u64::from_le_bytes(header[16..24].try_into().unwrap());
        let checksum = u32::from_le_bytes(header[24..28].try_into().unwrap());
        if count == 0 || len > file_len - HEADER_LEN as u64 {
            return Err(corrupt(path, "invalid series count or directory length"));
        }
        if len > MAX_DIRECTORY_BYTES as u64 {
            return Err(corrupt(path, "directory too large"));
        }
        Ok(Self {
            series_count: count,
            directory_len: len as usize,
            checksum,
        })
    }
}

fn read_directory(
    reader: &mut impl Read,
    path: &Path,
    file_len: u64,
) -> Result<(u32, Vec<u8>), StorageError> {
    let mut header = [0; HEADER_LEN];
    read_exact(reader, path, &mut header)?;
    let fields = Header::decode(&header, path, file_len)?;
    let mut directory = Vec::new();
    directory
        .try_reserve_exact(fields.directory_len)
        .map_err(|_| corrupt(path, "directory too large"))?;
    directory.resize(fields.directory_len, 0);
    read_exact(reader, path, &mut directory)?;
    if metadata_crc(&header[..HEADER_PREFIX_LEN], &directory) != fields.checksum {
        return Err(corrupt(path, "metadata checksum mismatch"));
    }
    Ok((fields.series_count, directory))
}

pub(super) fn read_segment(
    path: &Path,
    index: &mut Index,
    latest: &mut HashMap<SeriesId, u64>,
) -> Result<(BlockIndex, u64), StorageError> {
    let file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let (count, directory) = read_directory(&mut reader, path, len)?;
    let mut segment = SegmentReader {
        path,
        reader,
        len,
        offset: (HEADER_LEN + directory.len()) as u64,
        buffer: [0; MAX_BLOCK_BYTES],
    };
    let mut catalog = Reader::new(&directory);
    let mut blocks = BlockIndex::new();
    for _ in 0..count {
        let labels = decode_labels(&mut catalog).map_err(|e| corrupt(path, e))?;
        let id = index.encode(&labels).id;
        if blocks.contains_key(&id) {
            return Err(corrupt(path, "duplicate series"));
        }
        let series = segment.read_series(&mut catalog, id, latest)?;
        blocks.insert(id, series);
    }
    if !catalog.is_empty() || segment.offset != len {
        return Err(corrupt(path, "trailing bytes in directory or segment"));
    }
    Ok((blocks, len))
}

struct SegmentReader<'a> {
    path: &'a Path,
    reader: BufReader<File>,
    len: u64,
    offset: u64,
    buffer: [u8; MAX_BLOCK_BYTES],
}

impl SegmentReader<'_> {
    fn read_series(
        &mut self,
        catalog: &mut Reader,
        id: SeriesId,
        latest: &mut HashMap<SeriesId, u64>,
    ) -> Result<Vec<Block>, StorageError> {
        let count = catalog.read_u32().map_err(|e| corrupt(self.path, e))? as usize;
        if count == 0 || count > catalog.remaining() / DESCRIPTOR_LEN {
            return Err(corrupt(self.path, "invalid block count"));
        }
        let mut blocks = Vec::with_capacity(count);
        for _ in 0..count {
            let block = Block::decode(catalog).map_err(|e| corrupt(self.path, e))?;
            self.validate_block(&block, latest.get(&id).copied())?;
            latest.insert(id, block.end);
            blocks.push(block);
        }
        Ok(blocks)
    }

    fn validate_block(
        &mut self,
        block: &Block,
        previous_end: Option<u64>,
    ) -> Result<(), StorageError> {
        if !(1..=MAX_SAMPLES as u32).contains(&block.count) || block.offset != self.offset {
            return Err(corrupt(self.path, "invalid sample count or block offset"));
        }

        self.offset = self
            .offset
            .checked_add(block.byte_len() as u64)
            .filter(|&end| end <= self.len)
            .ok_or_else(|| corrupt(self.path, "block exceeds file length"))?;

        if previous_end.is_some_and(|last| last >= block.start) {
            return Err(corrupt(self.path, "overlapping time ranges"));
        }

        let data = read_block(&mut self.reader, self.path, block, &mut self.buffer)?;
        if timestamp(&data[0]) != block.start
            || timestamp(&data[data.len() - 1]) != block.end
            || data
                .windows(2)
                .any(|pair| timestamp(&pair[0]) >= timestamp(&pair[1]))
        {
            return Err(corrupt(self.path, "invalid block timestamps"));
        }

        Ok(())
    }
}

pub(super) fn verify_block_bytes(
    path: &Path,
    block: &Block,
    data: &[u8],
) -> Result<(), StorageError> {
    if crc32fast::hash(data) != block.checksum {
        return Err(corrupt(
            path,
            format!("block checksum mismatch at offset {}", block.offset),
        ));
    }
    Ok(())
}

pub(super) fn decode_block_range(
    block: &Block,
    data: &[u8],
    range: TimeRange,
    query_context: &QueryContext,
    out: &mut Vec<Sample>,
) -> Result<(), QueryError> {
    let _ = block; // once there's compression, decoder reads block encoding here

    let chunks = data.as_chunks::<SAMPLE_BYTES>().0;
    let samples = samples_in_range(chunks, range);

    query_context.add_loaded_samples(samples.len())?;
    out.reserve(samples.len());
    out.extend(samples.iter().map(decode_sample));

    Ok(())
}

fn read_block<'a>(
    reader: &mut impl Read,
    path: &Path,
    block: &Block,
    buffer: &'a mut [u8; MAX_BLOCK_BYTES],
) -> Result<&'a [[u8; SAMPLE_BYTES]], StorageError> {
    let data = &mut buffer[..block.byte_len()];
    read_exact(reader, path, data)?;
    verify_block_bytes(path, block, data)?;

    Ok(data.as_chunks::<SAMPLE_BYTES>().0)
}

fn samples_in_range(data: &[[u8; SAMPLE_BYTES]], range: TimeRange) -> &[[u8; SAMPLE_BYTES]] {
    let from = data.partition_point(|s| timestamp(s) < range.start);
    let to = data.partition_point(|s| timestamp(s) <= range.end);

    &data[from..to]
}

fn timestamp(bytes: &[u8; SAMPLE_BYTES]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

fn decode_sample(bytes: &[u8; SAMPLE_BYTES]) -> Sample {
    Sample::new(
        timestamp(bytes),
        f64::from_le_bytes(bytes[8..].try_into().unwrap()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_limits_directory_size_before_allocation() {
        let mut header = [0; HEADER_LEN];
        header[..8].copy_from_slice(MAGIC);
        header[8..12].copy_from_slice(&VERSION.to_le_bytes());
        header[12..16].copy_from_slice(&1u32.to_le_bytes());
        let decode = |len: u64| {
            let mut data = header;
            data[16..24].copy_from_slice(&len.to_le_bytes());
            let file_len = HEADER_LEN as u64 + len + SAMPLE_BYTES as u64;
            Header::decode(&data, Path::new("segment.seg"), file_len)
        };
        let limit = MAX_DIRECTORY_BYTES as u64;
        assert!(decode(limit).is_ok());
        assert!(matches!(
            decode(limit + 1),
            Err(StorageError::CorruptSegment(reason)) if reason.contains("directory too large")
        ));
    }

    #[test]
    fn writer_rejects_oversized_directory_during_sizing() {
        let value = "x".repeat(32 * 1024);
        let labels = LabelSet::from_pairs([("host", &value[..])]).unwrap();
        let batch = (Index::new().encode(&labels), vec![Sample::new(1, 1.0)]);
        let entries = vec![&batch; MAX_DIRECTORY_BYTES / value.len()];
        assert!(directory_size(&entries).is_err());
    }
}
