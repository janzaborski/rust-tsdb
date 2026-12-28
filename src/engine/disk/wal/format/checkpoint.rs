use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use super::super::Lsn;
use super::super::error::{CheckpointError, WalError};
use super::segment::sync_dir;

const FILE_NAME: &str = "checkpoint";
const TMP_FILE_NAME: &str = "checkpoint.tmp";
const ENCODED_LEN: usize = size_of::<u64>() + size_of::<u32>();

pub(crate) fn read_checkpoint_lsn(dir: &Path) -> Result<Lsn, WalError> {
    let bytes = match fs::read(dir.join(FILE_NAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Lsn(0)),
        Err(error) => return Err(error.into()),
    };

    if bytes.len() != ENCODED_LEN {
        return Err(CheckpointError::InvalidLength {
            expected: ENCODED_LEN,
            actual: bytes.len(),
        }
        .into());
    }

    let stored_crc = u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes"));
    if crc32fast::hash(&bytes[..8]) != stored_crc {
        return Err(CheckpointError::ChecksumMismatch.into());
    }

    let lsn = u64::from_le_bytes(bytes[..8].try_into().expect("8 bytes"));
    Ok(Lsn(lsn))
}

pub(crate) fn write_checkpoint_lsn(dir: &Path, lsn: Lsn) -> io::Result<()> {
    let lsn_bytes = lsn.0.to_le_bytes();
    let mut payload = [0u8; ENCODED_LEN];
    payload[..8].copy_from_slice(&lsn_bytes);
    payload[8..12].copy_from_slice(&crc32fast::hash(&lsn_bytes).to_le_bytes());

    let tmp_path = dir.join(TMP_FILE_NAME);
    let final_path = dir.join(FILE_NAME);

    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp_path)?;
    file.write_all(&payload)?;
    file.sync_all()?;
    drop(file);

    fs::rename(&tmp_path, &final_path)?;
    sync_dir(dir)
}
