use std::num::NonZeroUsize;
use std::thread::available_parallelism;
use std::time::Duration;

pub const DEFAULT_MAX_QUEUED_QUERIES: usize = 64;
pub const DEFAULT_QUERY_QUEUE_TIMEOUT: Duration = Duration::from_secs(10);
pub const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(2 * 60);

#[derive(Clone, Debug)]
pub struct QueryConfig {
    pub(crate) query_threads: NonZeroUsize,
    pub(crate) max_queued_queries: usize,
    pub(crate) query_queue_timeout: Duration,
    pub(crate) query_timeout: Duration,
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

    pub fn query_queue_timeout(mut self, query_queue_timeout: Duration) -> Self {
        self.query_config.query_queue_timeout = query_queue_timeout;
        self
    }

    pub fn query_timeout(mut self, query_timeout: Duration) -> Self {
        self.query_config.query_timeout = query_timeout;
        self
    }

    pub fn build(self) -> QueryConfig {
        self.query_config
    }
}
