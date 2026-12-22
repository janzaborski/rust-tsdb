use super::ApiConfig;
use super::status::{query_error_status, query_executor_error_status};
use crate::query::QueryDeadline;
use crate::server::query_executor::{QueryExecutor, QueryExecutorError};
use crate::{
    Db, QueryError,
    query::{self, EvaluateError},
};
use axum::{
    Json,
    body::Bytes,
    extract::{
        Form, Path, Query, State,
        rejection::{FormRejection, QueryRejection},
    },
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::{BTreeSet, HashMap},
    io,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

pub async fn instant_get(
    State(db): State<Arc<Db>>,
    State(api_config): State<ApiConfig>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Query<HashMap<String, String>>, QueryRejection>,
) -> Response {
    match params {
        Ok(Query(p)) => run(db, query_executor, p, true, api_config.query_lookback_ms).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}
pub async fn instant_post(
    State(db): State<Arc<Db>>,
    State(api_config): State<ApiConfig>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Form<HashMap<String, String>>, FormRejection>,
) -> Response {
    match params {
        Ok(Form(p)) => run(db, query_executor, p, true, api_config.query_lookback_ms).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}
pub async fn range_get(
    State(db): State<Arc<Db>>,
    State(api_config): State<ApiConfig>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Query<HashMap<String, String>>, QueryRejection>,
) -> Response {
    match params {
        Ok(Query(p)) => run(db, query_executor, p, false, api_config.query_lookback_ms).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}
pub async fn range_post(
    State(db): State<Arc<Db>>,
    State(api_config): State<ApiConfig>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Form<HashMap<String, String>>, FormRejection>,
) -> Response {
    match params {
        Ok(Form(p)) => run(db, query_executor, p, false, api_config.query_lookback_ms).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

type CatalogParams = Vec<(String, String)>;

pub async fn labels_get(
    State(db): State<Arc<Db>>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Query<CatalogParams>, QueryRejection>,
) -> Response {
    match params {
        Ok(Query(params)) => discover(db, query_executor, None, params).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

pub async fn labels_post(
    State(db): State<Arc<Db>>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Form<CatalogParams>, FormRejection>,
) -> Response {
    match params {
        Ok(Form(params)) => discover(db, query_executor, None, params).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

pub async fn label_values(
    State(db): State<Arc<Db>>,
    State(query_executor): State<QueryExecutor>,
    Path(name): Path<String>,
    params: Result<Query<CatalogParams>, QueryRejection>,
) -> Response {
    match params {
        Ok(Query(params)) => discover(db, query_executor, Some(name), params).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}

pub async fn metadata() -> Json<serde_json::Value> {
    Json(json!({"status":"success","data":{}}))
}

fn discovery_params(params: CatalogParams) -> Result<(Vec<query::Selector>, usize), String> {
    let (mut start, mut end) = (None, None);
    let mut limit = 0;
    let mut selectors = Vec::new();
    for (key, value) in params {
        match key.as_str() {
            "start" => start = Some(query::timestamp(&value)?),
            "end" => end = Some(query::timestamp(&value)?),
            "limit" => limit = value.parse().map_err(|_| "invalid limit")?,
            "match[]" => selectors.push(query::parse_discovery_selector(&value)?),
            _ => {}
        }
    }
    if let (Some(start), Some(end)) = (start, end)
        && start > end
    {
        return Err("start must not exceed end".into());
    }
    Ok((selectors, limit))
}

async fn discover(
    db: Arc<Db>,
    query_executor: QueryExecutor,
    name: Option<String>,
    params: CatalogParams,
) -> Response {
    if !db.is_running() {
        return query_error(&QueryError::Unavailable(db.db_state()));
    }
    let (selectors, limit) = match discovery_params(params) {
        Ok(params) => params,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };
    let result = query_executor
        .run(move |deadline| {
            let mut values = if selectors.is_empty() {
                let mut values = db.catalog(name.as_deref());
                values.sort_unstable();
                values
            } else {
                let mut values = BTreeSet::new();
                for selector in selectors {
                    for labels in db.series_labels(&selector.index_matchers()) {
                        if !selector.matches(&labels) {
                            continue;
                        }
                        match &name {
                            None => values.extend(labels.iter().map(|(key, _)| key.to_owned())),
                            Some(name) => values.extend(labels.get(name).map(str::to_owned)),
                        }
                    }
                }
                values.into_iter().collect()
            };
            if limit > 0 {
                values.truncate(limit);
            }
            success_body(&values, deadline)
        })
        .await;
    match result {
        Ok(Some(body)) => json_response(body),
        Ok(None) => timeout_error("query timed out".into()),
        Err(query_executor_error_value) => query_executor_error(&query_executor_error_value),
    }
}

/// A Prometheus API error body. `errorType` follows the status code.
fn error(status: StatusCode, message: String) -> Response {
    let error_type = match status {
        StatusCode::BAD_REQUEST => "bad_data",
        StatusCode::UNPROCESSABLE_ENTITY => "execution",
        StatusCode::SERVICE_UNAVAILABLE => "unavailable",
        _ => "internal",
    };
    error_with_type(status, error_type, message)
}

/// Prometheus reports a timeout as 503 like other unavailability, but with its own
/// `errorType`, so clients can tell "too slow" from "not serving".
fn timeout_error(message: String) -> Response {
    error_with_type(StatusCode::SERVICE_UNAVAILABLE, "timeout", message)
}

fn error_with_type(status: StatusCode, error_type: &str, message: String) -> Response {
    (
        status,
        Json(json!({"status":"error","errorType":error_type,"error":message})),
    )
        .into_response()
}

#[derive(Serialize)]
struct Success<'a, T> {
    status: &'static str,
    data: &'a T,
}

fn success_body(data: &impl Serialize, deadline: QueryDeadline) -> Option<Bytes> {
    let mut writer = DeadlineWriter {
        bytes: Vec::new(),
        written_since_check: 0,
        deadline,
    };
    match serde_json::to_writer(
        &mut writer,
        &Success {
            status: "success",
            data,
        },
    ) {
        Ok(()) => Some(writer.bytes.into()),
        Err(error) if error.io_error_kind() == Some(io::ErrorKind::TimedOut) => None,
        Err(error) => unreachable!("serializing to memory only fails on the deadline: {error}"),
    }
}

struct DeadlineWriter {
    bytes: Vec<u8>,
    written_since_check: usize,
    deadline: QueryDeadline,
}

impl DeadlineWriter {
    const CHECK_EVERY_BYTES: usize = 64 << 10;
}

impl io::Write for DeadlineWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.written_since_check += bytes.len();
        if self.written_since_check >= Self::CHECK_EVERY_BYTES {
            self.written_since_check = 0;
            if self.deadline.is_exceeded() {
                return Err(io::ErrorKind::TimedOut.into());
            }
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn json_response(body: Bytes) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn query_error(query_error: &QueryError) -> Response {
    error(query_error_status(query_error), query_error.to_string())
}

fn query_executor_error(query_executor_error: &QueryExecutorError) -> Response {
    match query_executor_error {
        QueryExecutorError::TimedOut | QueryExecutorError::QueueTimedOut => {
            timeout_error(query_executor_error.to_string())
        }
        QueryExecutorError::ShutDown
        | QueryExecutorError::Overloaded
        | QueryExecutorError::Panicked => error(
            query_executor_error_status(query_executor_error),
            query_executor_error.to_string(),
        ),
    }
}

fn evaluate_error(evaluate_error: &EvaluateError) -> Response {
    match evaluate_error {
        EvaluateError::Invalid(message) => error(StatusCode::BAD_REQUEST, message.clone()),
        EvaluateError::TooMuchData(message) => {
            error(StatusCode::UNPROCESSABLE_ENTITY, message.clone())
        }
        EvaluateError::Query(query_error_value) => query_error(query_error_value),
        EvaluateError::TimedOut => timeout_error(evaluate_error.to_string()),
    }
}
async fn run(
    db: Arc<Db>,
    query_executor: QueryExecutor,
    p: HashMap<String, String>,
    instant: bool,
    lookback_ms: u64,
) -> Response {
    if !db.is_running() {
        return query_error(&QueryError::Unavailable(db.db_state()));
    }
    let params = || -> Result<_, String> {
        let get = |k: &str| {
            p.get(k)
                .map(String::as_str)
                .ok_or_else(|| format!("missing {k}"))
        };
        let expr = query::parse(get("query")?)?;
        let (start, end, step) = if instant {
            let t = match p.get("time") {
                Some(t) => query::timestamp(t)?,
                None => SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64,
            };
            (t, t, 1)
        } else {
            (
                query::timestamp(get("start")?)?,
                query::timestamp(get("end")?)?,
                query::step(get("step")?)?,
            )
        };
        if start > end {
            return Err("start must not exceed end".into());
        }
        Ok((expr, start, end, step))
    };
    let (expr, start, end, step) = match params() {
        Ok(p) => p,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };
    match query_executor
        .run(move |deadline| {
            let evaluation_range = query::EvaluationRange {
                start,
                end,
                step,
                instant,
            };
            query::evaluate(&db, expr, evaluation_range, lookback_ms, deadline)
                .and_then(|data| success_body(&data, deadline).ok_or(EvaluateError::TimedOut))
        })
        .await
    {
        Ok(Ok(body)) => json_response(body),
        Ok(Err(evaluate_error_value)) => evaluate_error(&evaluate_error_value),
        Err(query_executor_error_value) => query_executor_error(&query_executor_error_value),
    }
}

pub async fn buildinfo() -> Json<serde_json::Value> {
    Json(
        json!({"status":"success","data":{"version":env!("CARGO_PKG_VERSION"),"revision":"","branch":"","buildUser":"tsdb","buildDate":"","goVersion":""}}),
    )
}

pub async fn ready(State(db): State<Arc<Db>>) -> StatusCode {
    if db.is_running() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
