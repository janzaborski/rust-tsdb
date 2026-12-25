use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;

use thiserror::Error;
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::engine::{CancelReason, QueryCancellation, QueryContext};
use crate::server::QueryConfig;

/// Runtime running queries
pub struct QueryRuntime {
    runtime: Option<Runtime>,
    query_slots: QuerySlots,
    shut_down: Arc<AtomicBool>,
    query_config: QueryConfig,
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
            shut_down: Arc::new(AtomicBool::new(false)),
            query_config: query_config.clone(),
        })
    }

    pub(crate) fn executor(&self) -> QueryExecutor {
        QueryExecutor::new(self)
    }
}

impl Drop for QueryRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            self.shut_down.store(true, Ordering::Release);
            self.query_slots.running.close();
            runtime.shutdown_background();
        }
    }
}

/// Runs queries on the query runtime.
#[derive(Clone, Debug)]
pub struct QueryExecutor {
    query_runtime_handle: Handle,
    query_slots: QuerySlots,
    shut_down: Arc<AtomicBool>,
    query_config: QueryConfig,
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

struct CancelGuard(Option<Arc<AtomicU8>>);

impl CancelGuard {
    fn cancel(mut self, reason: CancelReason) {
        if let Some(slot) = self.0.take() {
            slot.store(reason as u8, Ordering::Release);
        }
    }

    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if let Some(slot) = self.0.take() {
            let _ = slot.compare_exchange(
                0,
                CancelReason::ClientDisconnected as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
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
            shut_down: Arc::clone(&query_runtime.shut_down),
            query_config: query_runtime.query_config.clone(),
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

        let local_reason = Arc::new(AtomicU8::new(0));
        let cancel_guard = CancelGuard(Some(Arc::clone(&local_reason)));

        let query_context = QueryContext::new(
            QueryCancellation::new(Arc::clone(&self.shut_down), local_reason),
            self.query_config.max_query_samples.get(),
        );

        let join_handle = self.query_runtime_handle.spawn(async move {
            let _query_slot = query_slot;
            query_work(query_context)
        });

        let query_timeout = requested_timeout
            .into_iter()
            .chain(limit(self.query_config.query_timeout))
            .min();

        let joined = match query_timeout {
            Some(query_timeout) => match tokio::time::timeout(query_timeout, join_handle).await {
                Ok(joined) => {
                    cancel_guard.disarm();
                    joined
                }
                Err(_elapsed) => {
                    cancel_guard.cancel(CancelReason::TimedOut);
                    return Err(QueryExecutorError::TimedOut);
                }
            },
            None => {
                let joined = join_handle.await;
                cancel_guard.disarm();
                joined
            }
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
        self.shut_down.store(true, Ordering::Release);
    }

    pub(crate) fn query_config(&self) -> &QueryConfig {
        &self.query_config
    }
}
