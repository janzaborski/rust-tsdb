use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    Json,
    extract::{Query, State},
    http::StatusCode,
    response::Response,
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::status::query_error_status;
use super::write::write;
use crate::engine::{Db, SeriesResult, WriteBatch};
use crate::model::{LabelSet, Matcher, MatcherOperator, Sample, TimeRange};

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

pub(super) async fn read(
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
