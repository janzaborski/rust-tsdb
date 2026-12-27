use std::num::NonZeroUsize;

pub const DEFAULT_MAX_REQUEST_BODY_BYTES: NonZeroUsize = NonZeroUsize::new(16 << 20).unwrap();
pub const DEFAULT_MAX_DECOMPRESSED_BODY_BYTES: NonZeroUsize = NonZeroUsize::new(32 << 20).unwrap();

#[derive(Clone, Debug)]
pub struct ApiConfig {
    pub(crate) max_request_body_bytes: NonZeroUsize,
    pub(crate) max_decompressed_body_bytes: NonZeroUsize,
}

#[must_use]
pub struct ApiConfigBuilder {
    api_config: ApiConfig,
}

impl ApiConfig {
    pub fn builder() -> ApiConfigBuilder {
        ApiConfigBuilder {
            api_config: Self {
                max_request_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
                max_decompressed_body_bytes: DEFAULT_MAX_DECOMPRESSED_BODY_BYTES,
            },
        }
    }

    pub fn new() -> Self {
        Self::builder().api_config
    }
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ApiConfigBuilder {
    /// Largest request body accepted on any endpoint, as received (compressed for remote write).
    pub fn max_request_body_bytes(mut self, max_request_body_bytes: NonZeroUsize) -> Self {
        self.api_config.max_request_body_bytes = max_request_body_bytes;
        self
    }

    /// Largest remote-write body accepted after snappy decompression.
    pub fn max_decompressed_body_bytes(
        mut self,
        max_decompressed_body_bytes: NonZeroUsize,
    ) -> Self {
        self.api_config.max_decompressed_body_bytes = max_decompressed_body_bytes;
        self
    }

    pub fn build(self) -> ApiConfig {
        self.api_config
    }
}
