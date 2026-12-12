use std::num::NonZeroUsize;
use std::time::Duration;

use crate::server::api::ApiConfig;
use crate::server::engine_metrics::DEFAULT_ENGINE_METRICS_INTERVAL;
use crate::server::query_executor::default_query_threads;

pub const DEFAULT_MAX_QUEUED_QUERIES: usize = 64;
pub const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(2 * 60);

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub(crate) listen_address: String,
    pub(crate) api_config: ApiConfig,
    pub(crate) query_threads: NonZeroUsize,
    pub(crate) engine_metrics_interval: Duration,
    pub(crate) max_queued_queries: usize,
    pub(crate) query_timeout: Duration,
}

#[must_use]
pub struct ServerConfigBuilder {
    server_config: ServerConfig,
}

impl ServerConfig {
    pub fn builder(listen_address: impl Into<String>) -> ServerConfigBuilder {
        ServerConfigBuilder {
            server_config: Self {
                listen_address: listen_address.into(),
                api_config: ApiConfig::new(),
                query_threads: default_query_threads(),
                engine_metrics_interval: DEFAULT_ENGINE_METRICS_INTERVAL,
                max_queued_queries: DEFAULT_MAX_QUEUED_QUERIES,
                query_timeout: DEFAULT_QUERY_TIMEOUT,
            },
        }
    }

    pub fn new(listen_address: impl Into<String>) -> Self {
        Self::builder(listen_address).server_config
    }
}

impl ServerConfigBuilder {
    pub fn api_config(mut self, api_config: ApiConfig) -> Self {
        self.server_config.api_config = api_config;
        self
    }

    pub fn query_threads(mut self, query_threads: NonZeroUsize) -> Self {
        self.server_config.query_threads = query_threads;
        self
    }

    pub fn engine_metrics_interval(mut self, engine_metrics_interval: Duration) -> Self {
        self.server_config.engine_metrics_interval = engine_metrics_interval;
        self
    }

    pub fn max_queued_queries(mut self, max_queued_queries: usize) -> Self {
        self.server_config.max_queued_queries = max_queued_queries;
        self
    }

    pub fn query_timeout(mut self, query_timeout: Duration) -> Self {
        self.server_config.query_timeout = query_timeout;
        self
    }

    pub fn build(self) -> ServerConfig {
        self.server_config
    }
}
