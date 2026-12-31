use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    Json,
    extract::{Query, State},
    http::StatusCode,
    response::Response,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use super::prom::{error, evaluate_error, json_response, query_executor_error, success_body};
use super::write::write;
use crate::engine::{Db, QueryContext, QueryCursor, QueryError, WriteBatch};
use crate::model::{LabelSet, Matcher, MatcherOperator, Sample, TimeRange};
use crate::query::{format_prom_float, object};
use crate::server::query_executor::QueryExecutor;

#[derive(Deserialize)]
pub(super) struct WriteSeries {
    labels: HashMap<String, String>,
    samples: Vec<SampleDto>,
}

#[derive(Deserialize)]
pub(super) struct SampleDto {
    t: u64,
    v: f64,
}

pub(super) async fn write_json(
    State(db): State<Arc<Db>>,
    Json(body): Json<Vec<WriteSeries>>,
) -> Response {
    let mut series = Vec::with_capacity(body.len());

    for s in body {
        let labels =
            match LabelSet::from_pairs(s.labels.iter().map(|(n, v)| (n.as_str(), v.as_str()))) {
                Ok(labels) => labels,
                Err(err) => return error(StatusCode::BAD_REQUEST, err.to_string()),
            };
        let samples = s
            .samples
            .into_iter()
            .map(|d| Sample::new(d.t, d.v))
            .collect();
        series.push((labels, samples));
    }

    write(&db, WriteBatch { series }).await
}

pub(super) async fn read(
    State(db): State<Arc<Db>>,
    State(query_executor): State<QueryExecutor>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let (matchers, time_range) = match read_params(params) {
        Ok(params) => params,
        Err(message) => return error(StatusCode::BAD_REQUEST, message),
    };

    let result = query_executor
        .run(None, move |query_context| {
            let cursor = db.query(&matchers, time_range, &query_context)?;
            let data = to_matrix(cursor, &query_context)?;
            Ok(success_body(&data, &query_context)?)
        })
        .await;

    match result {
        Ok(Ok(body)) => json_response(body),
        Ok(Err(evaluate_error_value)) => evaluate_error(&evaluate_error_value),
        Err(query_executor_error_value) => query_executor_error(&query_executor_error_value),
    }
}

fn to_matrix(
    mut cursor: QueryCursor<'_>,
    query_context: &QueryContext,
) -> Result<Value, QueryError> {
    let mut result = Vec::with_capacity(cursor.series_count());

    while let Some((labels, samples)) = cursor.next_series()? {
        query_context.check_cancelled()?;
        let metric: Map<String, Value> = labels
            .iter()
            .map(|(name, value)| (name.to_owned(), value.into()))
            .collect();
        let values: Vec<Value> = samples
            .iter()
            .map(|sample| {
                json!([
                    sample.timestamp as f64 / 1000.0,
                    format_prom_float(sample.value)
                ])
            })
            .collect();
        result.push(object([
            ("metric", metric.into()),
            ("values", values.into()),
        ]));
    }

    Ok(object([
        ("resultType", "matrix".into()),
        ("result", result.into()),
    ]))
}

fn read_params(params: HashMap<String, String>) -> Result<(Vec<Matcher>, TimeRange), String> {
    let mut start = 0;
    let mut end = u64::MAX;
    let mut matchers = Vec::new();

    for (name, value) in params {
        match name.as_str() {
            "start" => start = milliseconds(&name, &value)?,
            "end" => end = milliseconds(&name, &value)?,
            "name" => matchers.push(Matcher::new("__name__", value, MatcherOperator::Equal)),
            _ => matchers.push(Matcher::new(name, value, MatcherOperator::Equal)),
        }
    }

    Ok((matchers, TimeRange::new(start, end)))
}

fn milliseconds(name: &str, value: &str) -> Result<u64, String> {
    value
        .parse()
        .map_err(|_| format!("{name} must be an unsigned integer in milliseconds"))
}
