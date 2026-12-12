use std::num::NonZeroUsize;

pub const DEFAULT_QUERY_LOOKBACK_MS: u64 = 300_000;
pub const DEFAULT_MAX_REQUEST_BODY_BYTES: NonZeroUsize = NonZeroUsize::new(16 << 20).unwrap();
pub const DEFAULT_MAX_DECOMPRESSED_BODY_BYTES: NonZeroUsize = NonZeroUsize::new(32 << 20).unwrap();

#[derive(Clone, Debug)]
pub struct ApiConfig {
    pub(crate) query_lookback_ms: u64,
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
                query_lookback_ms: DEFAULT_QUERY_LOOKBACK_MS,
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
    /// Maximum age of a sample for plain metric selectors, in milliseconds of sample time.
    /// Zero requires a sample at the evaluation timestamp.
    pub fn query_lookback_ms(mut self, query_lookback_ms: u64) -> Self {
        self.api_config.query_lookback_ms = query_lookback_ms;
        self
    }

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
