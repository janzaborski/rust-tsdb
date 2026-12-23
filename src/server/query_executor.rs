use std::sync::Arc;
use std::time::Duration;

use thiserror::Error;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::engine::QueryContext;
use crate::server::QueryConfig;
use std::num::NonZeroUsize;

/// Runtime running queries
pub struct QueryRuntime {
    runtime: Option<Runtime>,
    query_slots: QuerySlots,
    cancel_all: CancellationToken,
    query_timeout: Option<Duration>,
    max_query_samples: NonZeroUsize,
}

#[derive(Clone, Debug)]
struct QuerySlots {
    admitted: Arc<Semaphore>,
    running: Arc<Semaphore>,
    queue_timeout: Option<Duration>,
}

struct QuerySlot {
    _admitted: OwnedSemaphorePermit,
    _running: OwnedSemaphorePermit,
}

fn limit(timeout: Duration) -> Option<Duration> {
    (!timeout.is_zero()).then_some(timeout)
}

impl QuerySlots {
    fn new(query_config: &QueryConfig) -> Self {
        let query_threads = query_config.query_threads.get();
        let admitted = query_threads.saturating_add(query_config.max_queued_queries);

        Self {
            admitted: Arc::new(Semaphore::new(admitted.min(Semaphore::MAX_PERMITS))),
            running: Arc::new(Semaphore::new(query_threads)),
            queue_timeout: limit(query_config.query_queue_timeout),
        }
    }

    async fn acquire(&self) -> Result<QuerySlot, QueryExecutorError> {
        let admitted = Arc::clone(&self.admitted)
            .try_acquire_owned()
            .map_err(|_| QueryExecutorError::Overloaded)?;

        let thread_available = Arc::clone(&self.running).acquire_owned();
        let running = match self.queue_timeout {
            Some(queue_timeout) => tokio::time::timeout(queue_timeout, thread_available)
                .await
                .map_err(|_elapsed| QueryExecutorError::QueueTimedOut)?,
            None => thread_available.await,
        }
        .map_err(|_closed| QueryExecutorError::ShutDown)?;

        Ok(QuerySlot {
            _admitted: admitted,
            _running: running,
        })
    }
}

impl QueryRuntime {
    pub fn build(query_config: &QueryConfig) -> std::io::Result<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(query_config.query_threads.get())
            .thread_name("query")
            .build()?;

        Ok(Self {
            runtime: Some(runtime),
            query_slots: QuerySlots::new(query_config),
            cancel_all: CancellationToken::new(),
            query_timeout: limit(query_config.query_timeout),
            max_query_samples: query_config.max_query_samples,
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
    query_slots: QuerySlots,
    cancel_all: CancellationToken,
    query_timeout: Option<Duration>,
    max_query_samples: NonZeroUsize,
}

#[derive(Error, Debug)]
pub(crate) enum QueryExecutorError {
    #[error("query runtime is shut down")]
    ShutDown,

    #[error("query task panicked")]
    Panicked,

    #[error("too many queries running or waiting; retry later")]
    Overloaded,

    #[error("query waited too long for a free thread; retry later")]
    QueueTimedOut,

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
            query_slots: query_runtime.query_slots.clone(),
            cancel_all: query_runtime.cancel_all.clone(),
            query_timeout: query_runtime.query_timeout,
            max_query_samples: query_runtime.max_query_samples,
        }
    }

    pub(crate) async fn run<T, F>(
        &self,
        requested_timeout: Option<Duration>,
        query_work: F,
    ) -> Result<T, QueryExecutorError>
    where
        F: FnOnce(QueryContext) -> T + Send + 'static,
        T: Send + 'static,
    {
        let query_slot = self.query_slots.acquire().await?;
        let cancellation = self.cancel_all.child_token();
        let _cancel_on_drop = cancellation.clone().drop_guard();
        let query_context = QueryContext::new(cancellation, self.max_query_samples.get());

        let join_handle = self.query_runtime_handle.spawn(async move {
            let _query_slot = query_slot;
            query_work(query_context)
        });

        let query_timeout = requested_timeout
            .into_iter()
            .chain(self.query_timeout)
            .min();
        let joined = match query_timeout {
            Some(query_timeout) => tokio::time::timeout(query_timeout, join_handle)
                .await
                .map_err(|_elapsed| QueryExecutorError::TimedOut)?,
            None => join_handle.await,
        };
        joined.map_err(|join_error| {
            if join_error.is_panic() {
                QueryExecutorError::Panicked
            } else {
                QueryExecutorError::ShutDown
            }
        })
    }

    pub(crate) fn shut_down(&self) {
        self.query_slots.running.close();
        self.cancel_all.cancel();
    }
}
