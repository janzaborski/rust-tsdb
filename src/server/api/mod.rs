mod decode;
mod prom;

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::engine::db::{Db, QueryError, SeriesResult, WriteBatch, WriteError};
use crate::engine::metrics::Metric;
use crate::model::{LabelSet, Matcher, MatcherOperator, Sample, TimeRange};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRef, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use decode::DecodeError;
use serde::Deserialize;
use serde_json::{Value, json};

pub const DEFAULT_QUERY_LOOKBACK_MS: u64 = 300_000;
pub const DEFAULT_MAX_REQUEST_BODY_BYTES: NonZeroUsize = NonZeroUsize::new(16 << 20).unwrap();
pub const DEFAULT_MAX_DECOMPRESSED_BODY_BYTES: NonZeroUsize = NonZeroUsize::new(32 << 20).unwrap();

#[derive(Clone, Debug)]
pub struct ApiConfig {
    pub(crate) query_lookback_ms: u64,
    pub(crate) max_request_body_bytes: NonZeroUsize,
    pub(crate) max_decompressed_body_bytes: NonZeroUsize,
}

#[must_use]
pub struct ApiConfigBuilder {
    api_config: ApiConfig,
}

impl ApiConfig {
    pub fn builder() -> ApiConfigBuilder {
        ApiConfigBuilder {
            api_config: Self {
                query_lookback_ms: DEFAULT_QUERY_LOOKBACK_MS,
                max_request_body_bytes: DEFAULT_MAX_REQUEST_BODY_BYTES,
                max_decompressed_body_bytes: DEFAULT_MAX_DECOMPRESSED_BODY_BYTES,
            },
        }
    }

    pub fn new() -> Self {
        Self::builder().api_config
    }
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ApiConfigBuilder {
    /// Maximum age of a sample for plain metric selectors, in milliseconds of sample time.
    /// Zero requires a sample at the evaluation timestamp.
    pub fn query_lookback_ms(mut self, query_lookback_ms: u64) -> Self {
        self.api_config.query_lookback_ms = query_lookback_ms;
        self
    }

    /// Largest request body accepted on any endpoint, as received (compressed for remote write).
    pub fn max_request_body_bytes(mut self, max_request_body_bytes: NonZeroUsize) -> Self {
        self.api_config.max_request_body_bytes = max_request_body_bytes;
        self
    }

    /// Largest remote-write body accepted after snappy decompression.
    pub fn max_decompressed_body_bytes(
        mut self,
        max_decompressed_body_bytes: NonZeroUsize,
    ) -> Self {
        self.api_config.max_decompressed_body_bytes = max_decompressed_body_bytes;
        self
    }

    pub fn build(self) -> ApiConfig {
        self.api_config
    }
}

#[derive(Clone)]
struct ApiState {
    db: Arc<Db>,
    api_config: ApiConfig,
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

pub fn router(db: Arc<Db>, api_config: ApiConfig) -> Router {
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
        .route("/api/v1/write", post(remote_write))
        .route("/debug/write_json", post(write_json))
        .route("/debug/read", get(read))
        .layer(DefaultBodyLimit::max(
            api_config.max_request_body_bytes.get(),
        ))
        .with_state(ApiState { db, api_config })
}

async fn engine_metrics(State(db): State<Arc<Db>>) -> Response {
    match tokio::task::spawn_blocking(move || db.render_engine_metrics()).await {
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

async fn remote_write(
    State(db): State<Arc<Db>>,
    State(api_config): State<ApiConfig>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(e) = check_remote_headers(&headers) {
        return e.into_response();
    }
    match decode::decompress(&body, api_config.max_decompressed_body_bytes.get())
        .and_then(|raw| decode::decode_write_request(&raw))
    {
        Ok(series) => write(&db, WriteBatch { series }).await,
        Err(decode_error) => {
            (decode_error_status(&decode_error), decode_error.to_string()).into_response()
        }
    }
}

fn decode_error_status(decode_error: &DecodeError) -> StatusCode {
    match decode_error {
        DecodeError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        DecodeError::Snappy(_)
        | DecodeError::Truncated
        | DecodeError::Varint
        | DecodeError::WireType(..)
        | DecodeError::Utf8
        | DecodeError::EmptyLabelName
        | DecodeError::DuplicateLabel(_)
        | DecodeError::NegativeTimestamp(_) => StatusCode::BAD_REQUEST,
    }
}

fn check_remote_headers(headers: &HeaderMap) -> Result<(), (StatusCode, String)> {
    let value = |name| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    };
    let content_type = value(header::CONTENT_TYPE);
    let supported = content_type.starts_with("application/x-protobuf")
        && content_type
            .split(';')
            .filter_map(|p| p.trim().strip_prefix("proto="))
            .all(|p| p == "prometheus.WriteRequest");
    if !supported {
        let msg = format!("unsupported content type {content_type:?}");
        return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, msg));
    }
    if !value(header::CONTENT_ENCODING).eq_ignore_ascii_case("snappy") {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected Content-Encoding: snappy".into(),
        ));
    }
    Ok(())
}

async fn write(db: &Db, batch: WriteBatch) -> Response {
    db.metrics.add(Metric::ClientSamples, batch.sample_count());
    match db.write(batch) {
        Ok(lsn) => {
            db.wait(lsn).await;
            StatusCode::NO_CONTENT.into_response()
        }
        Err(e) => (write_error_status(&e), e.to_string()).into_response(),
    }
}

fn write_error_status(write_error: &WriteError) -> StatusCode {
    match write_error {
        WriteError::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
        WriteError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

fn query_error_status(query_error: &QueryError) -> StatusCode {
    match query_error {
        QueryError::InvalidTimeRange { .. } => StatusCode::BAD_REQUEST,
        QueryError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        QueryError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[derive(Deserialize)]
struct WriteSeries {
    labels: HashMap<String, String>,
    samples: Vec<SampleDto>,
}

#[derive(Deserialize)]
struct SampleDto {
    t: u64,
    v: f64,
}

async fn write_json(State(db): State<Arc<Db>>, Json(body): Json<Vec<WriteSeries>>) -> Response {
    let batch = WriteBatch {
        series: body
            .into_iter()
            .map(|s| {
                let labels =
                    LabelSet::from_pairs(s.labels.iter().map(|(n, v)| (n.as_str(), v.as_str())));
                let samples = s
                    .samples
                    .into_iter()
                    .map(|d| Sample::new(d.t, d.v))
                    .collect();
                (labels, samples)
            })
            .collect(),
    };
    write(&db, batch).await
}

async fn read(
    State(db): State<Arc<Db>>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<Value>, (StatusCode, String)> {
    let mut start = 0u64;
    let mut end = u64::MAX;
    let mut matchers = Vec::new();
    for (k, v) in params {
        match k.as_str() {
            "start" => {
                start = v.parse().map_err(|_| {
                    (
                        StatusCode::BAD_REQUEST,
                        "start must be an unsigned integer in milliseconds".to_owned(),
                    )
                })?;
            }
            "end" => {
                end = v.parse().map_err(|_| {
                    (
                        StatusCode::BAD_REQUEST,
                        "end must be an unsigned integer in milliseconds".to_owned(),
                    )
                })?;
            }
            "name" => matchers.push(Matcher::new("__name__", v, MatcherOperator::Equal)),
            _ => matchers.push(Matcher::new(k, v, MatcherOperator::Equal)),
        }
    }

    let results = db
        .query(&matchers, TimeRange::new(start, end))
        .map_err(|e| (query_error_status(&e), e.to_string()))?;
    Ok(Json(to_matrix(results)))
}

fn to_matrix(results: Vec<SeriesResult>) -> Value {
    let result: Vec<Value> = results
        .into_iter()
        .map(|s| {
            let metric: serde_json::Map<String, Value> = (&s.labels)
                .into_iter()
                .map(|(n, v)| (n.to_owned(), Value::String(v.to_owned())))
                .collect();
            let values: Vec<Value> = s
                .samples
                .iter()
                // Prometheus matrix: [ <seconds as float>, "<value as string>" ]
                .map(|smp| json!([smp.timestamp as f64 / 1000.0, smp.value.to_string()]))
                .collect();
            json!({ "metric": metric, "values": values })
        })
        .collect();

    json!({
        "status": "success",
        "data": { "resultType": "matrix", "result": result }
    })
}
