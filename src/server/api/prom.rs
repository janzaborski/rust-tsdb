use super::status::{query_error_status, query_executor_error_status};
use crate::engine::CancelReason;
use crate::engine::metrics::unix_millis;
use crate::server::query_executor::{QueryExecutor, QueryExecutorError};
use crate::{
    engine::{Cancelled, Db, QueryContext, QueryError},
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
};

pub async fn instant_get(
    State(db): State<Arc<Db>>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Query<HashMap<String, String>>, QueryRejection>,
) -> Response {
    match params {
        Ok(Query(p)) => run(db, query_executor, p, true).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}
pub async fn instant_post(
    State(db): State<Arc<Db>>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Form<HashMap<String, String>>, FormRejection>,
) -> Response {
    match params {
        Ok(Form(p)) => run(db, query_executor, p, true).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}
pub async fn range_get(
    State(db): State<Arc<Db>>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Query<HashMap<String, String>>, QueryRejection>,
) -> Response {
    match params {
        Ok(Query(p)) => run(db, query_executor, p, false).await,
        Err(e) => error(StatusCode::BAD_REQUEST, e.to_string()),
    }
}
pub async fn range_post(
    State(db): State<Arc<Db>>,
    State(query_executor): State<QueryExecutor>,
    params: Result<Form<HashMap<String, String>>, FormRejection>,
) -> Response {
    match params {
        Ok(Form(p)) => run(db, query_executor, p, false).await,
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
        .run(None, move |query_context| {
            let mut values = if selectors.is_empty() {
                let mut values = db.catalog(name.as_deref());
                values.sort_unstable();

                values
            } else {
                let mut values = BTreeSet::new();

                for selector in selectors {
                    query_context.check_cancelled()?;

                    for (step_index, labels) in db
                        .series_labels(&selector.index_matchers())
                        .into_iter()
                        .enumerate()
                    {
                        if step_index.is_multiple_of(256) {
                            query_context.check_cancelled()?;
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

            success_body(&values, &query_context)
        })
        .await;

    match result {
        Ok(Ok(body)) => json_response(body),
        Ok(Err(cancelled)) => cancelled_error(cancelled),
        Err(query_executor_error_value) => query_executor_error(&query_executor_error_value),
    }
}

pub(super) fn error(status: StatusCode, message: String) -> Response {
    let error_type = match status {
        StatusCode::BAD_REQUEST => "bad_data",
        StatusCode::UNPROCESSABLE_ENTITY => "execution",
        StatusCode::SERVICE_UNAVAILABLE => "unavailable",
        _ => "internal",
    };

    error_with_type(status, error_type, message)
}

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

pub(super) fn success_body(
    data: &impl Serialize,
    query_context: &QueryContext,
) -> Result<Bytes, Cancelled> {
    let mut writer = CancellableWriter {
        bytes: Vec::new(),
        written_since_check: 0,
        query_context,
        cancelled: None,
    };

    match serde_json::to_writer(
        &mut writer,
        &Success {
            status: "success",
            data,
        },
    ) {
        Ok(()) => Ok(writer.bytes.into()),
        Err(error) if error.is_io() => Err(writer
            .cancelled
            .expect("only cancellation fails writing to Vec")),
        Err(error) => unreachable!("query results always serialize: {error}"),
    }
}

struct CancellableWriter<'a> {
    bytes: Vec<u8>,
    written_since_check: usize,
    query_context: &'a QueryContext,
    cancelled: Option<Cancelled>,
}

impl CancellableWriter<'_> {
    const CHECK_EVERY_BYTES: usize = 64 << 10;
}

impl io::Write for CancellableWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.written_since_check += bytes.len();

        if self.written_since_check >= Self::CHECK_EVERY_BYTES {
            self.written_since_check = 0;
            if let Err(cancelled) = self.query_context.check_cancelled() {
                self.cancelled = Some(cancelled);
                return Err(io::Error::other(cancelled));
            }
        }

        self.bytes.extend_from_slice(bytes);

        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn json_response(body: Bytes) -> Response {
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

fn cancelled_error(cancelled: Cancelled) -> Response {
    match cancelled.0 {
        CancelReason::TimedOut => timeout_error(cancelled.to_string()),
        CancelReason::Shutdown | CancelReason::ClientDisconnected => {
            error(StatusCode::SERVICE_UNAVAILABLE, cancelled.to_string())
        }
    }
}

fn query_error(query_error: &QueryError) -> Response {
    match query_error {
        QueryError::Cancelled(cancelled) => cancelled_error(*cancelled),
        _ => error(query_error_status(query_error), query_error.to_string()),
    }
}

pub(super) fn query_executor_error(query_executor_error: &QueryExecutorError) -> Response {
    match query_executor_error {
        QueryExecutorError::QueueTimedOut | QueryExecutorError::TimedOut => {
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

pub(super) fn evaluate_error(evaluate_error: &EvaluateError) -> Response {
    match evaluate_error {
        EvaluateError::Invalid(message) => error(StatusCode::BAD_REQUEST, message.clone()),
        EvaluateError::TooMuchData(message) => {
            error(StatusCode::UNPROCESSABLE_ENTITY, message.clone())
        }
        EvaluateError::Query(query_error_value) => query_error(query_error_value),
    }
}
async fn run(
    db: Arc<Db>,
    query_executor: QueryExecutor,
    p: HashMap<String, String>,
    instant: bool,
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
                None => unix_millis(),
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

        let timeout = match p.get("timeout") {
            Some(timeout) => query::timeout(timeout)?,
            None => None,
        };

        Ok((expr, start, end, step, timeout))
    };

    let (expr, start, end, step, timeout) = match params() {
        Ok(p) => p,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };

    let lookback_ms = query_executor.query_config().query_lookback_ms;

    // match query_executor
    //     .run(timeout, move |query_context| {
    //         let evaluation_range = query::EvaluationRange {
    //             start,
    //             end,
    //             step,
    //             instant,
    //         };
    //         let data = query::evaluate(&db, expr, evaluation_range, lookback_ms, &query_context)?;
    //         Ok(success_body(&data, &query_context)?)
    //     })
    //     .await
    // {
    //     Ok(Ok(body)) => json_response(body),
    //     Ok(Err(evaluate_error_value)) => evaluate_error(&evaluate_error_value),
    //     Err(query_executor_error_value) => query_executor_error(&query_executor_error_value),
    // }
    //
    match query_executor
        .run(timeout, move |query_context| {
            let evaluation_range = query::EvaluationRange {
                start,
                end,
                step,
                instant,
            };
            let body =
                query::evaluate_json(&db, expr, evaluation_range, lookback_ms, &query_context)?;
            Ok(Bytes::from(body))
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
