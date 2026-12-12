use thiserror::Error;
use tokio::runtime::Handle;

/// Runs queries on the query runtime.
#[derive(Clone, Debug)]
pub struct QueryExecutor {
    query_runtime_handle: Handle,
}

#[derive(Error, Debug)]
pub(crate) enum QueryExecutorError {
    #[error("query runtime is shut down")]
    ShutDown,

    #[error("query task panicked")]
    Panicked,
}

impl QueryExecutor {
    pub fn new(query_runtime_handle: Handle) -> Self {
        Self {
            query_runtime_handle,
        }
    }

    pub(crate) async fn run<T, F>(&self, query_work: F) -> Result<T, QueryExecutorError>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.query_runtime_handle
            .spawn(async move { query_work() })
            .await
            .map_err(|join_error| {
                if join_error.is_panic() {
                    QueryExecutorError::Panicked
                } else {
                    QueryExecutorError::ShutDown
                }
            })
    }
}
