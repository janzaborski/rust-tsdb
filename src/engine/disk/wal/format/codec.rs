use super::super::error::{AppendError, CodecError};
use super::record::{
    MAX_RECORD_BYTES, RecordHeader, RecordKind, SamplesEntry, SeriesEntry, WalRecord,
};
use crate::model::{LabelOffset, LabelSet, Sample, SeriesId};

const SAMPLE_ENCODED_LEN: usize = size_of::<u64>() + size_of::<f64>();
const LABEL_OFFSET_LEN: usize = 2 * size_of::<u32>();
const COUNTS_LEN: usize = size_of::<u32>() + size_of::<u32>();

pub(crate) fn encoded_label_len(labels: &LabelSet) -> usize {
    let (data, offsets) = labels.raw_parts();
    2 * size_of::<u32>() + offsets.len().saturating_mul(LABEL_OFFSET_LEN) + data.len()
}

pub(crate) fn encode_labels(labels: &LabelSet, out: &mut Vec<u8>) {
    let (data, offsets) = labels.raw_parts();

    put_u32(out, offsets.len() as u32);
    put_u32(out, data.len() as u32);
    out.reserve(offsets.len() * LABEL_OFFSET_LEN + data.len());

    for offset in offsets {
        put_u32(out, offset.name_start());
        put_u32(out, offset.value_start());
    }

    out.extend_from_slice(data);
}

pub(crate) fn decode_labels(reader: &mut Reader<'_>) -> Result<LabelSet, CodecError> {
    let offset_count = reader.read_u32()? as usize;
    let data_len = reader.read_u32()? as usize;

    if offset_count > reader.remaining() / LABEL_OFFSET_LEN {
        return Err(CodecError::UnexpectedEof);
    }

    let offsets = reader
        .take(offset_count * LABEL_OFFSET_LEN)?
        .as_chunks::<LABEL_OFFSET_LEN>()
        .0
        .iter()
        .map(|chunk| {
            let name_start = u32::from_le_bytes(chunk[..4].try_into().expect("4 bytes"));
            let value_start = u32::from_le_bytes(chunk[4..].try_into().expect("4 bytes"));
            LabelOffset::new(name_start, value_start)
        })
        .collect();

    let data = reader.take(data_len)?;

    LabelSet::from_raw_parts(data, offsets).ok_or(CodecError::InvalidLabels)
}

pub struct RecordEncoder<'a> {
    out: &'a mut Vec<u8>,
    series: u32,
    samples: u32,
}

impl<'a> RecordEncoder<'a> {
    pub fn new(out: &'a mut Vec<u8>) -> Self {
        out.clear();
        out.extend_from_slice(&[0u8; RecordHeader::ENCODED_LEN + COUNTS_LEN]);
        Self {
            out,
            series: 0,
            samples: 0,
        }
    }

    fn check_size(&self, additional: usize) -> Result<(), AppendError> {
        let new_payload = (self.out.len() - RecordHeader::ENCODED_LEN).saturating_add(additional);
        if new_payload > MAX_RECORD_BYTES as usize {
            Err(AppendError::RecordTooLarge(new_payload))
        } else {
            Ok(())
        }
    }

    pub fn series(&mut self, id: SeriesId, labels: &LabelSet) -> Result<(), AppendError> {
        let needed = size_of::<u64>() + encoded_label_len(labels);
        self.check_size(needed)?;

        self.series += 1;
        put_u64(self.out, id.0);
        encode_labels(labels, self.out);
        Ok(())
    }

    pub fn samples(&mut self, id: SeriesId, samples: &[Sample]) -> Result<(), AppendError> {
        if samples.is_empty() {
            return Ok(());
        }

        let needed =
            size_of::<u64>() + size_of::<u32>() + samples.len().saturating_mul(SAMPLE_ENCODED_LEN);
        self.check_size(needed)?;

        self.samples += 1;
        put_u64(self.out, id.0);
        put_u32(self.out, samples.len() as u32);
        self.out.reserve(samples.len() * SAMPLE_ENCODED_LEN);
        for sample in samples {
            put_u64(self.out, sample.timestamp);
            put_f64(self.out, sample.value);
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.series == 0 && self.samples == 0
    }

    pub fn finish(self) {
        let header_len = RecordHeader::ENCODED_LEN;

        self.out[header_len..header_len + 4].copy_from_slice(&self.series.to_le_bytes());
        self.out[header_len + 4..header_len + 8].copy_from_slice(&self.samples.to_le_bytes());

        let header = RecordHeader::for_payload(RecordKind::Write, &self.out[header_len..]);
        self.out[..header_len].copy_from_slice(&header.encode());
    }
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_f64(out: &mut Vec<u8>, value: f64) {
    out.extend_from_slice(&value.to_le_bytes());
}

pub fn decode(kind: RecordKind, payload: &[u8]) -> Result<WalRecord, CodecError> {
    let RecordKind::Write = kind;

    let mut reader = Reader::new(payload);

    let series_count = reader.read_u32()? as usize;
    let sample_entry_count = reader.read_u32()? as usize;

    if series_count.saturating_add(sample_entry_count)
        > reader.remaining() / (size_of::<u64>() + size_of::<u32>())
    {
        return Err(CodecError::UnexpectedEof);
    }

    let mut series = Vec::with_capacity(series_count);
    for _ in 0..series_count {
        let id = SeriesId(reader.read_u64()?);
        let labels = decode_labels(&mut reader)?;
        series.push(SeriesEntry { id, labels });
    }

    let mut samples = Vec::with_capacity(sample_entry_count);
    for _ in 0..sample_entry_count {
        let id = SeriesId(reader.read_u64()?);
        let sample_count = reader.read_u32()? as usize;
        if sample_count > reader.remaining() / SAMPLE_ENCODED_LEN {
            return Err(CodecError::UnexpectedEof);
        }

        let mut entry_samples = Vec::with_capacity(sample_count);
        for _ in 0..sample_count {
            entry_samples.push(Sample {
                timestamp: reader.read_u64()?,
                value: reader.read_f64()?,
            });
        }
        samples.push(SamplesEntry {
            id,
            samples: entry_samples,
        });
    }

    if !reader.is_empty() {
        return Err(CodecError::TrailingBytes);
    }

    Ok(WalRecord { series, samples })
}

pub(crate) struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        let end = self.pos.checked_add(len).ok_or(CodecError::UnexpectedEof)?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or(CodecError::UnexpectedEof)?;
        self.pos = end;
        Ok(slice)
    }

    pub(crate) fn read_u32(&mut self) -> Result<u32, CodecError> {
        Ok(u32::from_le_bytes(
            self.take(size_of::<u32>())?.try_into().expect("4 bytes"),
        ))
    }

    pub(crate) fn read_u64(&mut self) -> Result<u64, CodecError> {
        Ok(u64::from_le_bytes(
            self.take(size_of::<u64>())?.try_into().expect("8 bytes"),
        ))
    }

    fn read_f64(&mut self) -> Result<f64, CodecError> {
        Ok(f64::from_le_bytes(
            self.take(size_of::<f64>())?.try_into().expect("8 bytes"),
        ))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }
}
