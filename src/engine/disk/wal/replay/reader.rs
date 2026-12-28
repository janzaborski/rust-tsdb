use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read};
use std::path::{Path, PathBuf};

use super::super::{
    Lsn,
    error::{Corruption, WalError},
    format::{
        checkpoint, codec,
        record::{RecordHeader, RecordKind, record_crc},
        segment::{self, WalSegmentHeader, WalSegmentId},
    },
};
use super::resolver::{ReplaySink, ResolveStats, Resolver};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TruncatedTail {
    pub segment_id: WalSegmentId,
    pub offset: u64,
    pub dropped_bytes: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct ClosedWalSegment {
    pub path: PathBuf,
    pub end_lsn: Lsn,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    pub segments: usize,
    pub last_segment_id: Option<WalSegmentId>,
    pub records: u64,
    pub truncated: Option<TruncatedTail>,
    pub series: ResolveStats,
    pub checkpoint_lsn: Lsn,
    pub end_lsn: Lsn,
}

pub(crate) fn replay(
    dir: &Path,
    sink: &mut impl ReplaySink,
) -> Result<(RecoveryReport, Vec<ClosedWalSegment>), WalError> {
    let checkpoint_lsn = checkpoint::read_checkpoint_lsn(dir)?;
    let segments = segment::list_wal_segments(dir)?;

    let mut report = RecoveryReport {
        segments: segments.len(),
        last_segment_id: segments.last().map(|s| s.id),
        checkpoint_lsn,
        ..Default::default()
    };

    let mut resolver = Resolver::default();
    let mut closed_segments = Vec::with_capacity(segments.len());
    let mut payload_buf = Vec::new();
    let mut max_end_lsn = checkpoint_lsn;

    for seg in &segments {
        let mut reader = BufReader::with_capacity(1 << 20, File::open(&seg.path)?);

        let header = match read_segment_header(&mut reader)? {
            Ok(header) => header,
            Err(reason @ Corruption::UnsupportedVersion(_)) => {
                return Err(WalError::Corrupt {
                    segment_id: seg.id,
                    offset: 0,
                    reason,
                });
            }
            Err(_) if Some(seg.id) == report.last_segment_id => {
                drop(reader);
                let dropped_bytes = fs::metadata(&seg.path)?.len();
                fs::remove_file(&seg.path)?;
                segment::sync_dir(dir)?;
                report.truncated = Some(TruncatedTail {
                    segment_id: seg.id,
                    offset: 0,
                    dropped_bytes,
                });
                break;
            }
            Err(reason) => {
                return Err(WalError::Corrupt {
                    segment_id: seg.id,
                    offset: 0,
                    reason,
                });
            }
        };

        let mut offset = WalSegmentHeader::ENCODED_LEN as u64;
        let mut seg_end_lsn = header.first_lsn;

        loop {
            let corrupt = |reason| WalError::Corrupt {
                segment_id: seg.id,
                offset,
                reason,
            };

            match read_record(&mut reader, &mut payload_buf)? {
                Ok(None) => break,
                Ok(Some(kind)) => {
                    let record_len = (RecordHeader::ENCODED_LEN + payload_buf.len()) as u64;
                    let record_end_lsn = seg_end_lsn.0.checked_add(record_len).map(Lsn).ok_or(
                        WalError::Corrupt {
                            segment_id: seg.id,
                            offset: 0,
                            reason: Corruption::InvalidHeader,
                        },
                    )?;

                    if record_end_lsn > checkpoint_lsn {
                        let record =
                            codec::decode(kind, &payload_buf).map_err(|e| corrupt(e.into()))?;
                        resolver.apply(record, sink);
                        report.records += 1;
                    }

                    offset += record_len;
                    seg_end_lsn = record_end_lsn;
                }
                Err(_) if Some(seg.id) == report.last_segment_id => {
                    drop(reader);
                    let dropped_bytes = truncate(&seg.path, offset)?;
                    report.truncated = Some(TruncatedTail {
                        segment_id: seg.id,
                        offset,
                        dropped_bytes,
                    });
                    break;
                }
                Err(reason) => return Err(corrupt(reason)),
            }
        }

        max_end_lsn = max_end_lsn.max(seg_end_lsn);
        closed_segments.push(ClosedWalSegment {
            path: seg.path.clone(),
            end_lsn: seg_end_lsn,
        });
    }

    report.series = resolver.finish();
    report.end_lsn = max_end_lsn;

    Ok((report, closed_segments))
}

fn read_segment_header(reader: &mut impl Read) -> io::Result<Result<WalSegmentHeader, Corruption>> {
    let mut header_bytes = [0u8; WalSegmentHeader::ENCODED_LEN];

    if read_full(reader, &mut header_bytes)? < header_bytes.len() {
        return Ok(Err(Corruption::Truncated));
    }

    Ok(WalSegmentHeader::decode(&header_bytes))
}

type ReadResult = Result<Option<RecordKind>, Corruption>;

fn read_record(reader: &mut impl Read, payload_buf: &mut Vec<u8>) -> io::Result<ReadResult> {
    let mut header_bytes = [0u8; RecordHeader::ENCODED_LEN];

    match read_full(reader, &mut header_bytes)? {
        0 => return Ok(Ok(None)),
        n if n < header_bytes.len() => return Ok(Err(Corruption::Truncated)),
        _ => {}
    }

    let header = match RecordHeader::decode(&header_bytes) {
        Ok(header) => header,
        Err(reason) => return Ok(Err(reason)),
    };

    payload_buf.resize(header.len as usize, 0);
    if read_full(reader, payload_buf)? < payload_buf.len() {
        return Ok(Err(Corruption::Truncated));
    }

    if record_crc(header.kind, header.len, payload_buf) != header.crc {
        return Ok(Err(Corruption::ChecksumMismatch));
    }

    Ok(Ok(Some(header.kind)))
}

fn truncate(path: &Path, offset: u64) -> io::Result<u64> {
    let file = OpenOptions::new().write(true).open(path)?;
    let len = file.metadata()?.len();

    file.set_len(offset)?;
    file.sync_all()?;

    Ok(len.saturating_sub(offset))
}

fn read_full(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut read_total = 0;

    while read_total < buf.len() {
        match reader.read(&mut buf[read_total..]) {
            Ok(0) => break,
            Ok(n) => read_total += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }

    Ok(read_total)
}
