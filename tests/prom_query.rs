use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use tower::ServiceExt;
use tsdb::{
    ApiConfig, DEFAULT_MAX_BUFFER_SAMPLES, Db, DbConfig, QueryConfig, QueryExecutor, QueryRuntime,
    WriteBatch,
    model::{LabelSet, Sample},
    router,
};

fn db_config(path: &Path, buffer_flush_threshold_samples: usize) -> DbConfig {
    // The hard limit may not be below the flush threshold, so a threshold meant as
    // "never flush" raises the limit with it.
    let max_buffer_samples = buffer_flush_threshold_samples.max(DEFAULT_MAX_BUFFER_SAMPLES.get());
    DbConfig::builder(path)
        .buffer_flush_threshold_samples(NonZeroUsize::new(buffer_flush_threshold_samples).unwrap())
        .max_buffer_samples(NonZeroUsize::new(max_buffer_samples).unwrap())
        .build()
        .unwrap()
}

/// A real query runtime, like the server's. Keep it alive as long as any router
/// built from it: queries on a dropped runtime fail with 503 "shut down".
fn query_runtime() -> QueryRuntime {
    QueryRuntime::build(&QueryConfig::new()).unwrap()
}

#[tokio::test]
async fn queries_merge_disk_and_memory_and_survive_restart() {
    let query_runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(db_config(dir.path(), 2)).unwrap());
    let labels =
        LabelSet::from_pairs([("__name__", "temperature_celsius"), ("host", "a")]).unwrap();
    for (t, v) in [(1000, 1.0), (2000, 2.0), (3000, 3.0)] {
        db.write(WriteBatch {
            series: vec![(labels.clone(), vec![Sample::new(t, v)])],
        })
        .unwrap();
    }
    let app = router(
        db.clone(),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    let response = app
        .clone()
        .oneshot(
            Request::post("/api/v1/query_range")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(
                    "query=temperature_celsius%7Bhost%3D%22a%22%7D&start=1&end=3&step=1s",
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let result: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(
        result["data"]["result"][0]["values"],
        json!([[1.0, "1"], [2.0, "2"], [3.0, "3"]])
    );
    let (status, result) = request_json(
        &app,
        "/api/v1/query_range?query=sum_over_time%28temperature_celsius%5B2s%5D%29&start=2&end=3&step=1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result["data"],
        json!({"resultType":"matrix","result":[{"metric":{"host":"a"},"values":[[2.0,"3"],[3.0,"5"]]}]})
    );
    db.flush().unwrap();
    drop(app);
    drop(db);
    let app = router(
        Arc::new(Db::open(db_config(dir.path(), 2)).unwrap()),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    let response = app
        .oneshot(
            Request::get("/api/v1/query?query=temperature_celsius&time=3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let result: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(result["data"]["result"][0]["value"], json!([3.0, "3"]));
}

#[tokio::test]
async fn retention_hides_expired_samples_from_debug_lookback_and_windows() {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    let runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    let config = DbConfig::builder(dir.path())
        .retention(Duration::from_secs(60))
        .build()
        .unwrap();
    let db = Arc::new(Db::open(config).unwrap());
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let labels = LabelSet::from_pairs([("__name__", "cpu")]).unwrap();
    db.write(WriteBatch {
        series: vec![(
            labels,
            vec![
                Sample::new((now - 120) * 1000, 7.0),
                Sample::new(now * 1000, 3.0),
            ],
        )],
    })
    .unwrap();
    db.flush().unwrap();
    let app = router(db, ApiConfig::new(), QueryExecutor::new(&runtime));
    let (_, body) = request_json(&app, "/debug/read", None).await;
    assert_eq!(
        body["data"]["result"][0]["values"],
        json!([[now as f64, "3"]])
    );
    let (status, body) = request_json(
        &app,
        &format!("/api/v1/query?query=cpu&time={}", now - 10),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["result"], json!([]));
    let (status, body) = request_json(
        &app,
        &format!("/api/v1/query?query=sum_over_time%28cpu%5B5m%5D%29&time={now}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["result"][0]["value"], json!([now as f64, "3"]));
}

async fn request_json(
    app: &axum::Router,
    uri: &str,
    form: Option<&'static str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder().uri(uri);
    let body = match form {
        Some(form) => {
            request = request
                .method("POST")
                .header("content-type", "application/x-www-form-urlencoded");
            Body::from(form)
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn selector_lookback_is_configurable_for_instant_and_range_queries() {
    let query_runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(db_config(dir.path(), usize::MAX / 2)).unwrap());
    db.write(WriteBatch {
        series: vec![(
            LabelSet::from_pairs([("__name__", "cpu")]).unwrap(),
            vec![Sample::new(1000, 4.0)],
        )],
    })
    .unwrap();

    let short_runtime = QueryRuntime::build(
        &QueryConfig::builder()
            .query_lookback_ms(500)
            .build()
            .unwrap(),
    )
    .unwrap();
    let short = router(
        db.clone(),
        ApiConfig::new(),
        QueryExecutor::new(&short_runtime),
    );
    for (uri, form, expected) in [
        (
            "/api/v1/query?query=cpu&time=1.5",
            None,
            json!([{"metric":{"__name__":"cpu"},"value":[1.5,"4"]}]),
        ),
        ("/api/v1/query", Some("query=cpu&time=1.501"), json!([])),
        (
            "/api/v1/query_range?query=cpu&start=1&end=2&step=500ms",
            None,
            json!([{"metric":{"__name__":"cpu"},"values":[[1.0,"4"],[1.5,"4"]]}]),
        ),
        (
            "/api/v1/query_range",
            Some("query=avg_over_time%28cpu%5B2s%5D%29&start=2&end=3&step=1s"),
            json!([{"metric":{},"values":[[2.0,"4"]]}]),
        ),
    ] {
        let (status, body) = request_json(&short, uri, form).await;
        assert_eq!(status, StatusCode::OK, "{uri} {body}");
        assert_eq!(body["data"]["result"], expected, "{uri}");
    }

    let exact_runtime =
        QueryRuntime::build(&QueryConfig::builder().query_lookback_ms(0).build().unwrap()).unwrap();
    let exact = router(
        db.clone(),
        ApiConfig::new(),
        QueryExecutor::new(&exact_runtime),
    );
    let (_, body) = request_json(
        &exact,
        "/api/v1/query_range?query=cpu&start=1&end=2&step=1s",
        None,
    )
    .await;
    assert_eq!(body["data"]["result"][0]["values"], json!([[1.0, "4"]]));

    let default = router(db, ApiConfig::new(), QueryExecutor::new(&query_runtime));
    let (_, body) = request_json(&default, "/api/v1/query?query=cpu&time=301", None).await;
    assert_eq!(body["data"]["result"][0]["value"], json!([301.0, "4"]));
}

#[tokio::test]
async fn discovers_metrics_and_labels_from_the_catalog_after_restart() {
    let query_runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(db_config(dir.path(), 100)).unwrap());
    let app = router(
        db.clone(),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    let metrics = "/api/v1/label/__name__/values";
    let (status, body) = request_json(&app, metrics, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"status":"success","data":[]}));

    db.write(WriteBatch {
        series: vec![
            (
                LabelSet::from_pairs([("__name__", "memory"), ("host", "z")]).unwrap(),
                vec![Sample::new(1, 1.0)],
            ),
            (
                LabelSet::from_pairs([("__name__", "cpu"), ("host", "b"), ("region", "west")])
                    .unwrap(),
                vec![Sample::new(1, 1.0)],
            ),
            (
                LabelSet::from_pairs([("__name__", "cpu"), ("host", "a"), ("region", "west")])
                    .unwrap(),
                vec![Sample::new(1, 1.0)],
            ),
        ],
    })
    .unwrap();
    db.flush().unwrap();
    drop(app);
    drop(db);
    let app = router(
        Arc::new(Db::open(db_config(dir.path(), 100)).unwrap()),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    for (uri, form, expected) in [
        (metrics, None, json!(["cpu", "memory"])),
        (
            "/api/v1/labels",
            None,
            json!(["__name__", "host", "region"]),
        ),
        (
            "/api/v1/labels",
            Some("match%5B%5D=memory"),
            json!(["__name__", "host"]),
        ),
        (
            "/api/v1/label/host/values?match%5B%5D=%7B__name__%3D%22cpu%22%7D&start=10&end=20",
            None,
            json!(["a", "b"]),
        ),
        (
            "/api/v1/label/host/values?match%5B%5D=memory&match%5B%5D=cpu&match%5B%5D=cpu",
            None,
            json!(["a", "b", "z"]),
        ),
        (
            "/api/v1/label/host/values?match%5B%5D=memory&match%5B%5D=cpu&match%5B%5D=cpu&limit=2",
            None,
            json!(["a", "b"]),
        ),
        ("/api/v1/label/region/values?limit=0", None, json!(["west"])),
        ("/api/v1/label/unknown/values", None, json!([])),
        ("/api/v1/metadata", None, json!({})),
    ] {
        let (status, body) = request_json(&app, uri, form).await;
        assert_eq!(status, StatusCode::OK, "{uri} {body}");
        assert_eq!(body, json!({"status":"success","data":expected}), "{uri}");
    }
    for uri in [
        "/api/v1/labels?match%5B%5D=1%2B1",
        "/api/v1/labels?match%5B%5D=%7Bhost%3D~%22.%2B%22%7D",
        "/api/v1/labels?limit=-1",
        "/api/v1/labels?start=2&end=1",
    ] {
        let (status, body) = request_json(&app, uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(body["errorType"], "bad_data");
    }
}

#[tokio::test]
async fn health_scalar_empty_and_errors() {
    let query_runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    let app = router(
        Arc::new(Db::open(db_config(dir.path(), usize::MAX / 2)).unwrap()),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    for (uri, status, kind) in [
        ("/api/v1/query?query=1%2B1&time=1", 200, "scalar"),
        (
            "/api/v1/query_range?query=1%2B1&start=1&end=4&step=15",
            200,
            "matrix",
        ),
        ("/api/v1/query?query=absent&time=1", 200, "vector"),
        ("/api/v1/query?query=avg(cpu)", 400, ""),
        (
            "/api/v1/query?query=sum_over_time%28cpu%5B0s%5D%29",
            400,
            "",
        ),
        (
            "/api/v1/query?query=count_over_time%28cpu%5B5m%5D%29&time=1",
            200,
            "vector",
        ),
        (
            "/api/v1/query_range?query=cpu&start=3&end=1&step=1",
            400,
            "",
        ),
        (
            "/api/v1/query_range?query=cpu&start=1&end=3&step=0",
            400,
            "",
        ),
        (
            "/api/v1/query_range?query=cpu&start=0&end=12000&step=1",
            422,
            "",
        ),
    ] {
        let response = app
            .clone()
            .oneshot(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), status, "{uri}");
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        if status == 200 {
            assert_eq!(body["data"]["resultType"], kind);
        } else {
            assert_eq!(body["status"], "error");
            assert!(body["error"].is_string());
        }
    }
    for path in ["/readyz", "/healthz", "/api/v1/status/buildinfo"] {
        assert_eq!(
            app.clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }
}

#[tokio::test]
async fn range_query_rejects_more_than_one_million_result_points() {
    let query_runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(db_config(dir.path(), usize::MAX / 2)).unwrap());
    db.write(WriteBatch {
        series: (0..100)
            .map(|host| {
                let host = host.to_string();
                (
                    LabelSet::from_pairs([("__name__", "temperature"), ("host", host.as_str())])
                        .unwrap(),
                    vec![Sample::new(0, 7.0)],
                )
            })
            .collect(),
    })
    .unwrap();
    let app = router(db, ApiConfig::new(), QueryExecutor::new(&query_runtime));

    // Each of 100 series contributes 10,001 points within the default lookback.
    let (status, body) = request_json(
        &app,
        "/api/v1/query_range?query=temperature&start=0&end=10&step=1ms",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["status"], "error");
    assert_eq!(body["error"], "query exceeds 1000000 result points");

    let (status, body) = request_json(
        &app,
        "/api/v1/query_range?query=temperature%7Bhost%3D%220%22%7D&start=0&end=0&step=1ms",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["data"]["result"],
        json!([{"metric":{"__name__":"temperature","host":"0"},"values":[[0.0,"7"]]}])
    );
}

#[tokio::test]
async fn range_aggregations_use_the_same_window_across_disk_and_memory() {
    let query_runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(db_config(dir.path(), 4)).unwrap());
    let series = |host, samples: &[(u64, f64)]| {
        (
            LabelSet::from_pairs([("__name__", "temperature"), ("host", host)]).unwrap(),
            samples.iter().map(|&(t, v)| Sample::new(t, v)).collect(),
        )
    };
    db.write(WriteBatch {
        series: vec![
            series("a", &[(0, 100.0), (1000, 4.0)]),
            series("b", &[(0, 200.0), (1000, 8.0)]),
        ],
    })
    .unwrap();
    db.write(WriteBatch {
        series: vec![series("a", &[(3000, 2.0)]), series("b", &[(3000, 6.0)])],
    })
    .unwrap();
    let app = router(db, ApiConfig::new(), QueryExecutor::new(&query_runtime));
    for (function, a, b, next_a, next_b) in [
        ("avg", "3", "7", "2", "6"),
        ("min", "2", "6", "2", "6"),
        ("max", "4", "8", "2", "6"),
        ("sum", "6", "14", "2", "6"),
        ("count", "2", "2", "1", "1"),
    ] {
        // At t=3 the window is (0, 3], at t=4 it is (1, 4], and at t=6 it is empty.
        let uri = format!(
            "/api/v1/query_range?query={function}_over_time%28temperature%5B3s%5D%29&start=3&end=6&step=1s"
        );
        let (status, mut body) = request_json(&app, &uri, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["data"]["result"]
            .as_array_mut()
            .unwrap()
            .sort_by_key(|series| series["metric"]["host"].as_str().unwrap().to_owned());
        assert_eq!(
            body,
            json!({"status":"success","data":{"resultType":"matrix","result":[
                {"metric":{"host":"a"},"values":[[3.0,a],[4.0,next_a],[5.0,next_a]]},
                {"metric":{"host":"b"},"values":[[3.0,b],[4.0,next_b],[5.0,next_b]]}
            ]}}),
            "{function}"
        );
    }
}
