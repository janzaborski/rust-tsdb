use std::num::NonZeroUsize;
use std::thread::available_parallelism;

use thiserror::Error;
use tokio::runtime::{Builder, Handle, Runtime};

pub fn default_query_threads() -> NonZeroUsize {
    let cpus = available_parallelism().map_or(1, NonZeroUsize::get);
    NonZeroUsize::new(cpus / 2).unwrap_or(NonZeroUsize::MIN)
}

/// Runtime running queries
pub(crate) struct QueryRuntime {
    runtime: Option<Runtime>,
}

impl QueryRuntime {
    pub(crate) fn build(query_threads: NonZeroUsize) -> std::io::Result<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(query_threads.get())
            .thread_name("query")
            .build()?;
        Ok(Self {
            runtime: Some(runtime),
        })
    }

    pub(crate) fn executor(&self) -> QueryExecutor {
        let runtime = self.runtime.as_ref().expect("present until dropped");
        QueryExecutor::new(runtime.handle().clone())
    }
}

impl Drop for QueryRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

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
