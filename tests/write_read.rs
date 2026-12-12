use std::num::NonZeroUsize;
use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tower::ServiceExt;
use tsdb::{
    ApiConfig, DEFAULT_MAX_QUEUED_QUERIES, DEFAULT_QUERY_TIMEOUT, Db, DbConfig, QueryExecutor,
    QueryRuntime, WriteBatch,
    model::{LabelSet, Sample},
    router,
};

fn temp_db() -> (Arc<Db>, tempfile::TempDir) {
    let never_flush = NonZeroUsize::new(usize::MAX / 2).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db_config = DbConfig::builder(dir.path())
        .buffer_flush_threshold_samples(never_flush)
        .max_buffer_samples(never_flush)
        .build()
        .unwrap();
    let db = Arc::new(Db::open(db_config).unwrap());
    (db, dir)
}

/// A real query runtime, like the server's. Keep it alive as long as any router
/// built from it: queries on a dropped runtime fail with 503 "shut down".
fn query_runtime() -> QueryRuntime {
    QueryRuntime::build(
        NonZeroUsize::MIN,
        DEFAULT_MAX_QUEUED_QUERIES,
        DEFAULT_QUERY_TIMEOUT,
    )
    .unwrap()
}

#[tokio::test]
async fn write_then_read_roundtrips() {
    let query_runtime = query_runtime();
    let (db, _dir) = temp_db();
    let app = router(db, ApiConfig::new(), QueryExecutor::new(&query_runtime));

    let write_body = json!([{
        "labels": {"__name__": "cpu_usage", "host": "abc"},
        "samples": [
            {"t": 1719000000000u64, "v": 0.5},
            {"t": 1719000001000u64, "v": 1.5}
        ]
    }]);

    let write_res = app
        .clone()
        .oneshot(
            Request::post("/debug/write_json")
                .header("content-type", "application/json")
                .body(Body::from(write_body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(write_res.status(), StatusCode::NO_CONTENT);

    let read_res = app
        .oneshot(
            Request::get(
                "/debug/read?name=cpu_usage&host=abc&start=1719000000000&end=1719000002000",
            )
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(read_res.status(), StatusCode::OK);

    let bytes = to_bytes(read_res.into_body(), usize::MAX).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();

    assert_eq!(body["status"], "success");
    assert_eq!(body["data"]["resultType"], "matrix");

    let series = &body["data"]["result"][0];
    assert_eq!(series["metric"]["__name__"], "cpu_usage");
    assert_eq!(series["metric"]["host"], "abc");

    let values = series["values"].as_array().unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[0], json!([1719000000.0, "0.5"]));
    assert_eq!(values[1], json!([1719000001.0, "1.5"]));
}

#[tokio::test]
async fn empty_series_writes_do_not_break_reads_or_change_existing_samples() {
    let query_runtime = query_runtime();
    let (db, _dir) = temp_db();
    let app = router(db, ApiConfig::new(), QueryExecutor::new(&query_runtime));

    for body in [
        json!([
            {"labels": {"__name__": "empty"}, "samples": []},
            {"labels": {"__name__": "cpu"}, "samples": [{"t": 100, "v": 1.0}]}
        ]),
        json!([{ "labels": {"__name__": "cpu"}, "samples": [] }]),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::post("/debug/write_json")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    let response = app
        .oneshot(Request::get("/debug/read").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        body,
        json!({
            "status": "success",
            "data": {
                "resultType": "matrix",
                "result": [{"metric": {"__name__": "cpu"}, "values": [[0.1, "1"]]}]
            }
        })
    );
}

#[tokio::test]
async fn read_rejects_malformed_and_reversed_time_ranges() {
    let query_runtime = query_runtime();
    let (db, _dir) = temp_db();
    let app = router(db, ApiConfig::new(), QueryExecutor::new(&query_runtime));
    for query in [
        "start=oops",
        "end=bad",
        "start=",
        "end=",
        "start=-1",
        "end=-1",
        "start=1.5",
        "end=1.5",
        "start=18446744073709551616",
        "end=18446744073709551616",
        "start=200&end=100",
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::get(format!("/debug/read?{query}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{query}");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert!(
            !bytes.is_empty(),
            "{query} should explain the invalid input"
        );
    }
}

#[tokio::test]
async fn read_preserves_default_and_inclusive_time_bounds() {
    let query_runtime = query_runtime();
    let (db, _dir) = temp_db();
    db.write(WriteBatch {
        series: vec![(
            LabelSet::from_pairs([("__name__", "cpu")]),
            vec![
                Sample::new(0, 0.0),
                Sample::new(100, 1.0),
                Sample::new(u64::MAX, 2.0),
            ],
        )],
    })
    .unwrap();
    let app = router(db, ApiConfig::new(), QueryExecutor::new(&query_runtime));

    for (uri, expected_count) in [
        ("/debug/read", 3),
        ("/debug/read?start=100", 2),
        ("/debug/read?end=100", 2),
        ("/debug/read?start=100&end=100", 1),
        ("/debug/read?start=0&end=0", 1),
        (
            "/debug/read?start=18446744073709551615&end=18446744073709551615",
            1,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body["data"]["result"][0]["values"]
                .as_array()
                .unwrap()
                .len(),
            expected_count,
            "{uri}"
        );
    }
}

#[tokio::test]
async fn writes_discard_old_and_duplicate_samples_and_still_return_success() {
    let query_runtime = query_runtime();
    let (db, _dir) = temp_db();
    let app = router(db, ApiConfig::new(), QueryExecutor::new(&query_runtime));
    for samples in [
        json!([{"t": 200, "v": 2}, {"t": 100, "v": 1}, {"t": 200, "v": 9}, {"t": 300, "v": 3}]),
        json!([{"t": 100, "v": 9}, {"t": 300, "v": 9}]),
        json!([{"t": 250, "v": 9}, {"t": 400, "v": 4}]),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::post("/debug/write_json")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!([{"labels": {"__name__": "cpu"}, "samples": samples}]).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }
    let response = app
        .oneshot(
            Request::get("/debug/read?name=cpu")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["data"]["result"].as_array().unwrap().len(), 1);
    assert_eq!(
        body["data"]["result"][0]["values"],
        json!([[0.2, "2"], [0.3, "3"], [0.4, "4"]])
    );
}
