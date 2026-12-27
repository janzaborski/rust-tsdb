use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::super::Lsn;
use super::super::error::{Corruption, WalError};

pub const WAL_SEGMENT_MAGIC: [u8; 8] = *b"MiNItsDB";
pub const WAL_SEGMENT_VERSION: u16 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalSegmentHeader {
    pub version: u16,
    pub first_lsn: Lsn,
}

impl WalSegmentHeader {
    pub const ENCODED_LEN: usize = 8 + 2 + 8;

    pub fn encode(&self) -> [u8; Self::ENCODED_LEN] {
        let mut out = [0u8; Self::ENCODED_LEN];

        out[0..8].copy_from_slice(&WAL_SEGMENT_MAGIC);
        out[8..10].copy_from_slice(&self.version.to_le_bytes());
        out[10..18].copy_from_slice(&self.first_lsn.0.to_le_bytes());

        out
    }

    pub fn decode(bytes: &[u8; Self::ENCODED_LEN]) -> Result<Self, Corruption> {
        if bytes[0..8] != WAL_SEGMENT_MAGIC {
            return Err(Corruption::InvalidHeader);
        }

        let version = u16::from_le_bytes([bytes[8], bytes[9]]);
        if version != WAL_SEGMENT_VERSION {
            return Err(Corruption::UnsupportedVersion(version));
        }

        let first_lsn = Lsn(u64::from_le_bytes(
            bytes[10..18].try_into().expect("8 bytes"),
        ));

        Ok(Self { version, first_lsn })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Ord, Hash)]
pub struct WalSegmentId(pub u64);

impl WalSegmentId {
    pub const FIRST: Self = Self(1);

    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl std::fmt::Display for WalSegmentId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSegmentInfo {
    pub id: WalSegmentId,
    pub path: PathBuf,
}

pub fn wal_segment_file_name(id: WalSegmentId) -> String {
    let raw = id.0;
    format!("wal-{raw:08}.log")
}

pub fn parse_wal_segment_id(path: &Path) -> Option<WalSegmentId> {
    let name = path.file_name()?.to_str()?;
    let raw: u64 = name
        .strip_prefix("wal-")?
        .strip_suffix(".log")?
        .parse()
        .ok()?;
    let id = WalSegmentId(raw);

    (name == wal_segment_file_name(id)).then_some(id)
}

pub fn list_wal_segments(dir: &Path) -> Result<Vec<WalSegmentInfo>, WalError> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };

    let mut out = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if let Some(id) = parse_wal_segment_id(&path) {
            out.push(WalSegmentInfo { id, path });
        }
    }

    out.sort_by_key(|segment| segment.id);

    Ok(out)
}

pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

pub struct ActiveWalSegment {
    pub info: WalSegmentInfo,
    file: Arc<File>,
    first_lsn: Lsn,
    written: u64,
}

impl ActiveWalSegment {
    pub fn create(dir: &Path, id: WalSegmentId, first_lsn: Lsn) -> io::Result<Self> {
        let path = dir.join(wal_segment_file_name(id));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;

        let header = WalSegmentHeader {
            version: WAL_SEGMENT_VERSION,
            first_lsn,
        };
        file.write_all(&header.encode())?;
        sync_dir(dir)?;

        Ok(Self {
            info: WalSegmentInfo { id, path },
            file: Arc::new(file),
            first_lsn,
            written: 0,
        })
    }

    pub fn first_lsn(&self) -> Lsn {
        self.first_lsn
    }

    pub fn written(&self) -> u64 {
        self.written
    }

    pub fn end_lsn(&self) -> Lsn {
        Lsn(self.first_lsn.0 + self.written)
    }

    pub fn file(&self) -> Arc<File> {
        Arc::clone(&self.file)
    }

    pub fn write(&mut self, buf: &[u8], writeback: bool) -> io::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }

        (&*self.file).write_all(buf)?;

        if writeback {
            let offset = WalSegmentHeader::ENCODED_LEN as u64 + self.written;
            if let Err(error) = start_writeback(&self.file, offset, buf.len() as u64) {
                tracing::warn!(
                    %error,
                    segment_id = self.info.id.0,
                    "WAL sync_file_range hint failed"
                );
            }
        }

        self.written += buf.len() as u64;

        Ok(())
    }

    pub fn sync(&self) -> io::Result<()> {
        self.file().sync_data()
    }
}

#[cfg(target_os = "linux")]
fn start_writeback(file: &File, offset: u64, len: u64) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let rc = unsafe {
        libc::sync_file_range(
            file.as_raw_fd(),
            offset as libc::off64_t,
            len as libc::off64_t,
            libc::SYNC_FILE_RANGE_WRITE,
        )
    };

    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn start_writeback(_file: &File, _offset: u64, _len: u64) -> io::Result<()> {
    Ok(())
}
