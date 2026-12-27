use thiserror::Error;

use crate::engine::disk::wal::format::segment::WalSegmentId;

#[derive(Error, Debug)]
pub enum Corruption {
    #[error("invalid segment header")]
    InvalidHeader,

    #[error("unsupported WAL segment version: {0}")]
    UnsupportedVersion(u16),

    #[error("record cut short")]
    Truncated,

    #[error("invalid record kind: {0}")]
    InvalidKind(u8),

    #[error("record length exceeds maximum: {0}")]
    InvalidLength(u32),

    #[error("checksum mismatch")]
    ChecksumMismatch,

    #[error("invalid record payload: {0}")]
    InvalidPayload(#[from] CodecError),
}

#[derive(Error, Debug)]
pub enum CodecError {
    #[error("unexpected end of input")]
    UnexpectedEof,

    #[error("trailing bytes after record")]
    TrailingBytes,

    #[error("invalid label set")]
    InvalidLabels,
}

#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointError {
    #[error("unexpected length: expected {expected} bytes, got {actual}")]
    InvalidLength { expected: usize, actual: usize },

    #[error("checksum mismatch")]
    ChecksumMismatch,
}

#[derive(Error, Debug)]
pub enum WalError {
    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("corrupt WAL segment {segment_id} at offset {offset}: {reason}")]
    Corrupt {
        segment_id: WalSegmentId,
        offset: u64,
        reason: Corruption,
    },

    #[error("corrupt WAL checkpoint: {0}")]
    CorruptCheckpoint(#[from] CheckpointError),

    #[error("invalid WAL config: {0}")]
    Config(String),
}

#[derive(Error, Debug)]
pub enum AppendError {
    #[error("record too large: {0} bytes")]
    RecordTooLarge(usize),

    #[error("WAL is closed")]
    Closed,
}
