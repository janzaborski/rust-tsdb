//

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

use crate::engine::disk::wal::CodecError;
use crate::engine::disk::wal::format::codec::{Reader, decode_labels, encode_labels, encoded_label_len};
use crate::engine::{Index, Series, StorageError};
use crate::model::{Sample, SeriesId};

const MAGIC: &[u8; 8] = b"tsdb67\0\0";
const VERSION: u32 = 1;
const HEADER_LEN: usize = 28;
const DESCRIPTOR_LEN: usize = 32;
const MAX_SAMPLES: usize = 1024;
const SAMPLE_BYTES: usize = 16;
pub(super) const MAX_BLOCK_BYTES: usize = MAX_SAMPLES * SAMPLE_BYTES;

//
pub(super) type BlockIndex = HashMap<SeriesId, Vec<Block>>;

//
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

    fn byte_len(&self) -> usize {
        self.count as usize * SAMPLE_BYTES
    }
}

fn metadata_crc(prefix: &[u8], directory: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(prefix);
    hasher.update(directory);
    hasher.finalize()
}

//
pub(super) fn write_segment(
    file: &mut File,
    entries: &[&(Arc<Series>, Vec<Sample>)],
) -> io::Result<(BlockIndex, u64)> {
    // Leave room for the directory so we can compute each CRC while writing the block.
    let directory_len: usize = entries
        .iter()
        .map(|(series, samples)| {
            encoded_label_len(&series.labels)
                + size_of::<u32>()
                + samples.len().div_ceil(MAX_SAMPLES) * DESCRIPTOR_LEN
        })
        .sum();
    let mut offset = (HEADER_LEN + directory_len) as u64;
    let mut writer = BufWriter::with_capacity(64 * 1024, file);
    writer.seek(SeekFrom::Start(offset))?;
    let mut directory = Vec::with_capacity(directory_len);
    let mut index = BlockIndex::with_capacity(entries.len());
    let mut buffer = Vec::with_capacity(MAX_BLOCK_BYTES);
    for (series, samples) in entries {
        encode_labels(&series.labels, &mut directory);
        let count = u32::try_from(samples.len().div_ceil(MAX_SAMPLES))
            .map_err(|_| io::Error::other("too many blocks in series"))?;
        directory.extend_from_slice(&count.to_le_bytes());
        let mut blocks = Vec::with_capacity(count as usize);
        for chunk in samples.chunks(MAX_SAMPLES) {
            buffer.clear();
            for sample in chunk {
                buffer.extend_from_slice(&sample.timestamp.to_le_bytes());
                buffer.extend_from_slice(&sample.value.to_bits().to_le_bytes());
            }
            let block = Block {
                start: chunk[0].timestamp,
                end: chunk[chunk.len() - 1].timestamp,
                offset,
                count: chunk.len() as u32,
                checksum: crc32fast::hash(&buffer),
            };
            block.encode(&mut directory);
            writer.write_all(&buffer)?;
            offset += buffer.len() as u64;
            blocks.push(block);
        }
        index.insert(series.id, blocks);
    }
    if directory.len() != directory_len {
        return Err(io::Error::other("segment directory length mismatch"));
    }
    let count = u32::try_from(entries.len()).map_err(|_| io::Error::other("too many series"))?;
    let mut header = Vec::with_capacity(HEADER_LEN);
    header.extend_from_slice(MAGIC);
    header.extend_from_slice(&VERSION.to_le_bytes());
    header.extend_from_slice(&count.to_le_bytes());
    header.extend_from_slice(&(directory_len as u64).to_le_bytes());
    header.extend_from_slice(&metadata_crc(&header, &directory).to_le_bytes());
    writer.rewind()?;
    writer.write_all(&header)?;
    writer.write_all(&directory)?;
    writer.flush()?;
    Ok((index, offset))
}

fn corrupt(path: &Path, reason: impl std::fmt::Display) -> StorageError {
    StorageError::CorruptSegment(format!("{}: {reason}", path.display()))
}

fn read_exact(reader: &mut impl Read, path: &Path, data: &mut [u8]) -> Result<(), StorageError> {
    reader.read_exact(data).map_err(|e| match e.kind() {
        io::ErrorKind::UnexpectedEof => corrupt(path, "unexpected end of file"),
        _ => e.into(),
    })
}

fn read_directory(
    reader: &mut impl Read,
    path: &Path,
    file_len: u64,
) -> Result<(u32, Vec<u8>), StorageError> {
    let mut header = [0; HEADER_LEN];
    read_exact(reader, path, &mut header)?;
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
    let len = usize::try_from(len).map_err(|_| corrupt(path, "directory too large"))?;
    let mut directory = Vec::new();
    directory
        .try_reserve_exact(len)
        .map_err(|_| corrupt(path, "directory too large"))?;
    directory.resize(len, 0);
    read_exact(reader, path, &mut directory)?;
    if metadata_crc(&header[..24], &directory) != checksum {
        return Err(corrupt(path, "metadata checksum mismatch"));
    }
    Ok((count, directory))
}

//
pub(super) fn read_segment(
    path: &Path,
    index: &mut Index,
    latest: &mut HashMap<SeriesId, u64>,
) -> Result<(BlockIndex, u64), StorageError> {
    let file = File::open(path)?;
    let len = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let (count, directory) = read_directory(&mut reader, path, len)?;
    let mut offset = (HEADER_LEN + directory.len()) as u64;
    let mut catalog = Reader::new(&directory);
    let mut blocks = BlockIndex::new();
    let mut buffer = [0; MAX_BLOCK_BYTES];
    for _ in 0..count {
        let labels = decode_labels(&mut catalog).map_err(|e| corrupt(path, e))?;
        let id = index.encode(&labels).id;
        if blocks.contains_key(&id) {
            return Err(corrupt(path, "duplicate series"));
        }
        let n = catalog.read_u32().map_err(|e| corrupt(path, e))? as usize;
        if n == 0 || n > catalog.remaining() / DESCRIPTOR_LEN {
            return Err(corrupt(path, "invalid block count"));
        }
        let mut series = Vec::with_capacity(n);
        for _ in 0..n {
            let block = Block::decode(&mut catalog).map_err(|e| corrupt(path, e))?;
            if !(1..=MAX_SAMPLES as u32).contains(&block.count) || block.offset != offset {
                return Err(corrupt(path, "invalid sample count or block offset"));
            }
            offset = offset
                .checked_add(block.byte_len() as u64)
                .filter(|&end| end <= len)
                .ok_or_else(|| corrupt(path, "block exceeds file length"))?;
            if latest.get(&id).is_some_and(|&last| last >= block.start) {
                return Err(corrupt(path, "overlapping time ranges"));
            }
            let data = read_block(&mut reader, path, &block, &mut buffer)?;
            if timestamp(&data[0]) != block.start
                || timestamp(&data[data.len() - 1]) != block.end
                || data
                    .windows(2)
                    .any(|pair| timestamp(&pair[0]) >= timestamp(&pair[1]))
            {
                return Err(corrupt(path, "invalid block timestamps"));
            }
            latest.insert(id, block.end);
            series.push(block);
        }
        blocks.insert(id, series);
    }
    if !catalog.is_empty() || offset != len {
        return Err(corrupt(path, "trailing bytes in directory or segment"));
    }
    Ok((blocks, len))
}

//
pub(super) fn read_block<'a>(
    reader: &mut impl Read,
    path: &Path,
    block: &Block,
    buffer: &'a mut [u8; MAX_BLOCK_BYTES],
) -> Result<&'a [[u8; SAMPLE_BYTES]], StorageError> {
    let data = &mut buffer[..block.byte_len()];
    read_exact(reader, path, data)?;
    if crc32fast::hash(data) != block.checksum {
        return Err(corrupt(
            path,
            format!("block checksum mismatch at offset {}", block.offset),
        ));
    }
    Ok(data.as_chunks::<SAMPLE_BYTES>().0)
}

pub(super) fn timestamp(bytes: &[u8; SAMPLE_BYTES]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

pub(super) fn decode_sample(bytes: &[u8; SAMPLE_BYTES]) -> Sample {
    Sample::new(
        timestamp(bytes),
        f64::from_le_bytes(bytes[8..].try_into().unwrap()),
    )
}
