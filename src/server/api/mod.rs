mod config;
mod debug;
mod decode;
mod prom;
mod status;
mod write;

use std::sync::Arc;

use axum::{
    Router,
    extract::{DefaultBodyLimit, FromRef, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};

use crate::server::engine_metrics::render_engine_metrics;
use crate::server::query_executor::QueryExecutor;
use crate::{engine::Db, server::query_executor};
pub use config::{
    ApiConfig, ApiConfigBuilder, DEFAULT_MAX_DECOMPRESSED_BODY_BYTES,
    DEFAULT_MAX_REQUEST_BODY_BYTES, DEFAULT_QUERY_LOOKBACK_MS,
};

#[derive(Clone)]
struct ApiState {
    db: Arc<Db>,
    api_config: ApiConfig,
    query_executor: QueryExecutor,
}

impl FromRef<ApiState> for Arc<Db> {
    fn from_ref(api_state: &ApiState) -> Self {
        Arc::clone(&api_state.db)
    }
}

impl FromRef<ApiState> for ApiConfig {
    fn from_ref(api_state: &ApiState) -> Self {
        api_state.api_config.clone()
    }
}

impl FromRef<ApiState> for QueryExecutor {
    fn from_ref(input: &ApiState) -> Self {
        input.query_executor.clone()
    }
}

pub fn router(db: Arc<Db>, api_config: ApiConfig, query_executor: QueryExecutor) -> Router {
    Router::new()
        .route(
            "/api/v1/query",
            get(prom::instant_get).post(prom::instant_post),
        )
        .route(
            "/api/v1/query_range",
            get(prom::range_get).post(prom::range_post),
        )
        .route("/api/v1/status/buildinfo", get(prom::buildinfo))
        .route(
            "/api/v1/labels",
            get(prom::labels_get).post(prom::labels_post),
        )
        .route("/api/v1/label/{name}/values", get(prom::label_values))
        .route("/api/v1/metadata", get(prom::metadata))
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/readyz", get(prom::ready))
        .route("/metrics", get(engine_metrics))
        .route("/api/v1/write", post(write::remote_write))
        .route("/debug/write_json", post(debug::write_json))
        .route("/debug/read", get(debug::read))
        .layer(DefaultBodyLimit::max(
            api_config.max_request_body_bytes.get(),
        ))
        .with_state(ApiState {
            db,
            api_config,
            query_executor,
        })
}

async fn engine_metrics(State(db): State<Arc<Db>>) -> Response {
    match tokio::task::spawn_blocking(move || render_engine_metrics(&db.metric_snapshot())).await {
        Ok(body) => (
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            body,
        )
            .into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
