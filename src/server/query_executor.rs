use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread::available_parallelism;

use thiserror::Error;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::Semaphore;

pub fn default_query_threads() -> NonZeroUsize {
    let cpus = available_parallelism().map_or(1, NonZeroUsize::get);
    NonZeroUsize::new(cpus / 2).unwrap_or(NonZeroUsize::MIN)
}

/// Runtime running queries
pub struct QueryRuntime {
    runtime: Option<Runtime>,
    admitted_queries: Arc<Semaphore>,
}

impl QueryRuntime {
    pub fn build(query_threads: NonZeroUsize, max_queued_queries: usize) -> std::io::Result<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(query_threads.get())
            .thread_name("query")
            .build()?;

        let admitted_queries = query_threads.get().saturating_add(max_queued_queries);

        Ok(Self {
            runtime: Some(runtime),
            admitted_queries: Arc::new(Semaphore::new(admitted_queries)),
        })
    }

    pub(crate) fn executor(&self) -> QueryExecutor {
        QueryExecutor::new(self)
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
    admitted_queries: Arc<Semaphore>,
}

#[derive(Error, Debug)]
pub(crate) enum QueryExecutorError {
    #[error("query runtime is shut down")]
    ShutDown,

    #[error("query task panicked")]
    Panicked,

    #[error("too many queries running or waiting; retry later")]
    Overloaded,
}

impl QueryExecutor {
    pub fn new(query_runtime: &QueryRuntime) -> Self {
        let runtime = query_runtime
            .runtime
            .as_ref()
            .expect("present until dropped");
        Self {
            query_runtime_handle: runtime.handle().clone(),
            admitted_queries: Arc::clone(&query_runtime.admitted_queries),
        }
    }

    pub(crate) async fn run<T, F>(&self, query_work: F) -> Result<T, QueryExecutorError>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let admission_permit = Arc::clone(&self.admitted_queries)
            .try_acquire_owned()
            .map_err(|_| QueryExecutorError::Overloaded)?;

        self.query_runtime_handle
            .spawn(async move {
                let _admission_permit = admission_permit;
                query_work()
            })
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
