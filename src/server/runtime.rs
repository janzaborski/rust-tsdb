use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::engine::{Db, DbConfig, DbError};
use crate::server::ServerConfig;
use crate::server::api::router;
use crate::server::engine_metrics::run_engine_metrics;
use crate::server::query_executor::QueryRuntime;

#[derive(Error, Debug)]
pub enum ServerError {
    #[error(transparent)]
    Db(#[from] DbError),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub struct ServerRuntime {
    db: Arc<Db>,
    listener: TcpListener,
    router: Router,
    query_runtime: QueryRuntime,
    engine_metrics_interval: Duration,
}

impl ServerRuntime {
    pub async fn start(
        db_config: DbConfig,
        server_config: ServerConfig,
    ) -> Result<Self, ServerError> {
        let ServerConfig {
            listen_address,
            api_config,
            query_config,
            engine_metrics_interval,
        } = server_config;

        let db = Arc::new(Db::open(db_config)?);
        let listener = TcpListener::bind(&listen_address).await?;
        let query_runtime = QueryRuntime::build(&query_config)?;
        let router = router(Arc::clone(&db), api_config, query_runtime.executor());

        Ok(Self {
            db,
            listener,
            router,
            query_runtime,
            engine_metrics_interval,
        })
    }

    pub fn local_address(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub async fn run_until_shutdown(
        self,
        shutdown_signal: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServerError> {
        let Self {
            db,
            listener,
            router,
            query_runtime,
            engine_metrics_interval,
            ..
        } = self;

        tracing::info!("listening on {}", listener.local_addr()?);

        let shutdown_token = CancellationToken::new();

        let background_tasks = TaskTracker::new();
        background_tasks.spawn({
            let shutdown_token = shutdown_token.clone();
            async move {
                tokio::select! {
                    _ = shutdown_signal => shutdown_token.cancel(),
                    _ = shutdown_token.cancelled() => {},
                }
            }
        });
        background_tasks.spawn(run_engine_metrics(
            Arc::clone(&db),
            engine_metrics_interval,
            shutdown_token.clone(),
        ));

        let stop_serving = {
            let shutdown_token = shutdown_token.clone();
            let query_executor = query_runtime.executor();
            async move {
                shutdown_token.cancelled().await;
                query_executor.shut_down();
            }
        };

        let served = axum::serve(listener, router)
            .with_graceful_shutdown(stop_serving)
            .await;

        shutdown_token.cancel();
        background_tasks.close();
        background_tasks.wait().await;
        drop(query_runtime);
        let shutdown = db.shutdown();
        served?;
        shutdown?;

        Ok(())
    }
}
