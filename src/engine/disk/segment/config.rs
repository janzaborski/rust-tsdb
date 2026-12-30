use std::num::NonZeroUsize;
use std::path::PathBuf;

pub const DEFAULT_SEGMENT_MMAP_CACHE_SIZE: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

#[derive(Clone, Debug)]
pub struct SegmentStoreConfig {
    pub(crate) dir: PathBuf,
    pub(crate) mmap_cache_size: NonZeroUsize,
}

#[must_use]
pub struct SegmentStoreConfigBuilder(SegmentStoreConfig);

impl SegmentStoreConfig {
    pub fn builder(dir: impl Into<PathBuf>) -> SegmentStoreConfigBuilder {
        SegmentStoreConfigBuilder(Self {
            dir: dir.into(),
            mmap_cache_size: DEFAULT_SEGMENT_MMAP_CACHE_SIZE,
        })
    }

    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self::builder(dir).0
    }
}

impl SegmentStoreConfigBuilder {
    pub fn mmap_cache_size(mut self, size: NonZeroUsize) -> Self {
        self.0.mmap_cache_size = size;
        self
    }

    pub fn build(self) -> SegmentStoreConfig {
        self.0
    }
}
