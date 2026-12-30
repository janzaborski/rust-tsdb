use std::io;
use std::path::Path;

#[cfg(unix)]
use std::fs::File;
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::ptr::NonNull;

#[cfg(unix)]
pub(super) struct Mmap {
    ptr: NonNull<u8>,
    len: usize,
}

#[cfg(unix)]
// SAFETY: Read only mapping of an immutable segment file
unsafe impl Send for Mmap {}
#[cfg(unix)]
unsafe impl Sync for Mmap {}

#[cfg(unix)]
impl Mmap {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        let file = File::open(path)?;
        let len_u64 = file.metadata()?.len();
        let len = usize::try_from(len_u64)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "segment too large to map"))?;

        if len == 0 {
            return Ok(Self {
                ptr: NonNull::dangling(),
                len: 0,
            });
        }

        // SAFETY: file exists, has an open descriptor, is of non-zero length, we request read-only
        // mapping
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };

        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }

        let ptr =
            NonNull::new(ptr.cast::<u8>()).ok_or_else(|| io::Error::other("mmap returned null"))?;

        Ok(Self { ptr, len })
    }

    pub(super) fn as_slice(&self) -> &[u8] {
        // SAFETY: if `len > 0`, `ptr` is a valid mapping of `len` immutable bytes, otherwise
        // `NonNull::dangling` allows for empty slices
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

#[cfg(unix)]
impl Drop for Mmap {
    fn drop(&mut self) {
        if self.len > 0 {
            // SAFETY: ptr and len came from a successful mmap
            let rc = unsafe { libc::munmap(self.ptr.as_ptr().cast::<libc::c_void>(), self.len) };

            if rc != 0 {
                let error = io::Error::last_os_error();
                tracing::error!(%error, len = self.len, "munmap failed in drop");
            }
        }
    }
}

#[cfg(not(unix))]
pub(super) struct Mmap {
    data: Box<[u8]>,
}

#[cfg(not(unix))]
impl Mmap {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        let data = std::fs::read(path)?.into_boxed_slice();

        Ok(Self { data })
    }

    pub(super) fn as_slice(&self) -> &[u8] {
        &self.data
    }
}
