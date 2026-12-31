mod query_config;

use std::time::Duration;

use crate::server::engine_metrics::DEFAULT_ENGINE_METRICS_INTERVAL;
use crate::{ServerError, server::api::ApiConfig};

pub use query_config::{
    DEFAULT_MAX_QUERY_POINTS, DEFAULT_MAX_QUERY_SAMPLES, DEFAULT_MAX_QUEUED_QUERIES,
    DEFAULT_QUERY_LOOKBACK_MS, DEFAULT_QUERY_QUEUE_TIMEOUT, DEFAULT_QUERY_TIMEOUT, QueryConfig,
};

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub(crate) listen_address: String,
    pub(crate) api_config: ApiConfig,
    pub(crate) query_config: QueryConfig,
    pub(crate) engine_metrics_interval: Option<Duration>,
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
                query_config: QueryConfig::new(),
                engine_metrics_interval: DEFAULT_ENGINE_METRICS_INTERVAL,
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

    pub fn query_config(mut self, query_config: QueryConfig) -> Self {
        self.server_config.query_config = query_config;
        self
    }

    pub fn engine_metrics_interval(mut self, engine_metrics_interval: Option<Duration>) -> Self {
        self.server_config.engine_metrics_interval = engine_metrics_interval;
        self
    }

    pub fn build(self) -> Result<ServerConfig, ServerError> {
        if self
            .server_config
            .engine_metrics_interval
            .is_some_and(|d| d.is_zero())
        {
            return Err(ServerError::Config(
                "engine_metrics_interval must be nonzero".into(),
            ));
        }
        Ok(self.server_config)
    }
}
