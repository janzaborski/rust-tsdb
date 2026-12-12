use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread::available_parallelism;
use std::time::Duration;

use thiserror::Error;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::Semaphore;

use crate::query::QueryDeadline;

pub fn default_query_threads() -> NonZeroUsize {
    let cpus = available_parallelism().map_or(1, NonZeroUsize::get);
    NonZeroUsize::new(cpus / 2).unwrap_or(NonZeroUsize::MIN)
}

/// Runtime running queries
pub struct QueryRuntime {
    runtime: Option<Runtime>,
    admitted_queries: Arc<Semaphore>,
    query_timeout: Duration,
}

impl QueryRuntime {
    pub fn build(
        query_threads: NonZeroUsize,
        max_queued_queries: usize,
        query_timeout: Duration,
    ) -> std::io::Result<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(query_threads.get())
            .thread_name("query")
            .build()?;

        let admitted_queries = query_threads.get().saturating_add(max_queued_queries);

        Ok(Self {
            runtime: Some(runtime),
            admitted_queries: Arc::new(Semaphore::new(admitted_queries)),
            query_timeout,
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
    query_timeout: Duration,
}

#[derive(Error, Debug)]
pub(crate) enum QueryExecutorError {
    #[error("query runtime is shut down")]
    ShutDown,

    #[error("query task panicked")]
    Panicked,

    #[error("too many queries running or waiting; retry later")]
    Overloaded,

    #[error("query timed out")]
    TimedOut,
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
            query_timeout: query_runtime.query_timeout,
        }
    }

    /// Runs `query_work` on a query runtime worker and waits for its result, for
    /// at most the query timeout. The deadline covers waiting for a thread too,
    /// and is passed to `query_work` so it can stop itself once the caller is gone.
    pub(crate) async fn run<T, F>(&self, query_work: F) -> Result<T, QueryExecutorError>
    where
        F: FnOnce(QueryDeadline) -> T + Send + 'static,
        T: Send + 'static,
    {
        let admission_permit = Arc::clone(&self.admitted_queries)
            .try_acquire_owned()
            .map_err(|_| QueryExecutorError::Overloaded)?;
        let deadline = QueryDeadline::after(self.query_timeout);

        let mut join_handle = self.query_runtime_handle.spawn(async move {
            let _admission_permit = admission_permit;
            query_work(deadline)
        });

        match tokio::time::timeout_at(deadline.instant().into(), &mut join_handle).await {
            Ok(joined) => joined.map_err(|join_error| {
                if join_error.is_panic() {
                    QueryExecutorError::Panicked
                } else {
                    QueryExecutorError::ShutDown
                }
            }),
            Err(_elapsed) => {
                join_handle.abort();
                Err(QueryExecutorError::TimedOut)
            }
        }
    }
}
