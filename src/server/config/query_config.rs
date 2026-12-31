use std::num::NonZeroUsize;
use std::thread::available_parallelism;
use std::time::Duration;

use super::super::ServerError;

pub const DEFAULT_MAX_QUEUED_QUERIES: usize = 64;
pub const DEFAULT_QUERY_QUEUE_TIMEOUT: Option<Duration> = Some(Duration::from_secs(10));
pub const DEFAULT_QUERY_TIMEOUT: Option<Duration> = None;
pub const DEFAULT_MAX_QUERY_SAMPLES: NonZeroUsize = NonZeroUsize::new(50_000_000).unwrap();
pub const DEFAULT_QUERY_LOOKBACK_MS: u64 = 300_000;
pub const DEFAULT_MAX_QUERY_POINTS: NonZeroUsize = NonZeroUsize::new(1_000_000).unwrap();

#[derive(Clone, Debug)]
pub struct QueryConfig {
    pub(crate) query_threads: NonZeroUsize,
    pub(crate) max_queued_queries: usize,
    pub(crate) query_queue_timeout: Option<Duration>,
    pub(crate) query_timeout: Option<Duration>,
    pub(crate) max_query_samples: NonZeroUsize,
    pub(crate) query_lookback_ms: u64,
    pub(crate) max_query_points: NonZeroUsize,
}

#[must_use]
pub struct QueryConfigBuilder {
    query_config: QueryConfig,
}

pub fn default_query_threads() -> NonZeroUsize {
    let cpus = available_parallelism().map_or(1, NonZeroUsize::get);
    NonZeroUsize::new(cpus / 2).unwrap_or(NonZeroUsize::MIN)
}

impl QueryConfig {
    pub fn builder() -> QueryConfigBuilder {
        QueryConfigBuilder {
            query_config: Self {
                query_threads: default_query_threads(),
                max_queued_queries: DEFAULT_MAX_QUEUED_QUERIES,
                query_queue_timeout: DEFAULT_QUERY_QUEUE_TIMEOUT,
                query_timeout: DEFAULT_QUERY_TIMEOUT,
                max_query_samples: DEFAULT_MAX_QUERY_SAMPLES,
                query_lookback_ms: DEFAULT_QUERY_LOOKBACK_MS,
                max_query_points: DEFAULT_MAX_QUERY_POINTS,
            },
        }
    }

    pub fn new() -> Self {
        Self::builder().query_config
    }
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl QueryConfigBuilder {
    pub fn query_threads(mut self, query_threads: NonZeroUsize) -> Self {
        self.query_config.query_threads = query_threads;
        self
    }

    pub fn max_queued_queries(mut self, max_queued_queries: usize) -> Self {
        self.query_config.max_queued_queries = max_queued_queries;
        self
    }

    pub fn query_queue_timeout(mut self, query_queue_timeout: Option<Duration>) -> Self {
        self.query_config.query_queue_timeout = query_queue_timeout;
        self
    }

    pub fn query_timeout(mut self, query_timeout: Option<Duration>) -> Self {
        self.query_config.query_timeout = query_timeout;
        self
    }

    pub fn max_query_samples(mut self, max_query_samples: NonZeroUsize) -> Self {
        self.query_config.max_query_samples = max_query_samples;
        self
    }

    pub fn query_lookback_ms(mut self, query_lookback_ms: u64) -> Self {
        self.query_config.query_lookback_ms = query_lookback_ms;
        self
    }

    pub fn max_query_points(mut self, max_query_points: NonZeroUsize) -> Self {
        self.query_config.max_query_points = max_query_points;
        self
    }

    pub fn build(self) -> Result<QueryConfig, ServerError> {
        if self
            .query_config
            .query_queue_timeout
            .is_some_and(|d| d.is_zero())
        {
            return Err(ServerError::Config(
                "query_queue_timeout must be nonzero".into(),
            ));
        }
        if self.query_config.query_timeout.is_some_and(|d| d.is_zero()) {
            return Err(ServerError::Config("query_timeout must be nonzero".into()));
        }
        Ok(self.query_config)
    }
}
