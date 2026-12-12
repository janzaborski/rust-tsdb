use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use tsdb::{
    ApiConfig, DEFAULT_MAX_QUEUED_QUERIES, DEFAULT_QUERY_TIMEOUT, Db, DbConfig, QueryExecutor,
    QueryRuntime, router, run_engine_metrics,
};

fn db_config(path: &Path, buffer_flush_threshold_samples: usize) -> DbConfig {
    DbConfig::builder(path)
        .buffer_flush_threshold_samples(NonZeroUsize::new(buffer_flush_threshold_samples).unwrap())
        .build()
        .unwrap()
}

/// Scrapes `/metrics` until `condition` holds for the body, failing after a few
/// seconds. Flushes happen in the background, so their effects are only eventual.
async fn scrape_until(app: &Router, what: &str, condition: impl Fn(&str) -> bool) -> String {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (_, body) = get(app, "/metrics").await;
            if condition(&body) {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

async fn get(app: &Router, path: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn metric(body: &str, name: &str) -> f64 {
    let prefix = format!("tsdb_engine_{name} ");
    body.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap()
        .parse()
        .unwrap()
}

async fn submit(app: &Router, name: &str, timestamps: &[u64]) -> StatusCode {
    let samples: Vec<_> = timestamps
        .iter()
        .map(|t| serde_json::json!({"t": t, "v": 1.0}))
        .collect();
    let body = serde_json::json!([{"labels": {"__name__": name}, "samples": samples}]);
    app.clone()
        .oneshot(
            Request::post("/debug/write_json")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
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
async fn scrape_observes_ordinary_writes_and_failed_readiness_without_sampling() {
    let query_runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    // A hard limit of 2 as well, so one buffered sample is an occupancy of 0.5.
    let db_config = DbConfig::builder(dir.path())
        .buffer_flush_threshold_samples(NonZeroUsize::new(2).unwrap())
        .max_buffer_samples(NonZeroUsize::new(2).unwrap())
        .build()
        .unwrap();
    let db = Arc::new(Db::open(db_config).unwrap());
    let app = router(
        Arc::clone(&db),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    // The reserved prefix is a convention. Ingestion treats all names alike.
    assert_eq!(
        submit(&app, "tsdb_engine_example", &[10, 10, 9]).await,
        StatusCode::NO_CONTENT
    );
    let (status, before) = get(&app, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert!(before.contains("# TYPE tsdb_engine_samples_accepted_total counter\n"));
    for (name, value) in [
        ("samples_offered_total", 3.0),
        ("http_samples_submitted_total", 3.0),
        ("samples_accepted_total", 1.0),
        ("samples_duplicate_total", 1.0),
        ("samples_out_of_order_total", 1.0),
        ("buffered_samples", 1.0),
        ("buffer_occupancy_ratio", 0.5),
    ] {
        assert_eq!(metric(&before, name), value);
    }
    assert_eq!(get(&app, "/metrics").await.0, StatusCode::OK);
    assert_eq!(
        submit(&app, "workload", &[10]).await,
        StatusCode::NO_CONTENT
    );
    let after = scrape_until(&app, "the flush", |body| metric(body, "segments") == 1.0).await;
    assert_eq!(metric(&after, "samples_accepted_total"), 2.0);
    assert_eq!(metric(&after, "buffered_samples"), 0.0);
    assert_eq!(metric(&after, "flushed_samples_total"), 2.0);
    assert_eq!(metric(&after, "segments"), 1.0);
    assert!(metric(&after, "segment_bytes") > 0.0);

    std::fs::create_dir(dir.path().join("segment-00000000000000000001.tmp")).unwrap();
    // The write itself succeeds; the background flush it triggers fails.
    assert_eq!(
        submit(&app, "workload", &[11, 12]).await,
        StatusCode::NO_CONTENT
    );
    scrape_until(&app, "the failed flush", |body| {
        metric(body, "ready") == 0.0
    })
    .await;
    assert_eq!(
        get(&app, "/readyz").await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    for path in [
        "/api/v1/query?query=workload&time=0.010",
        "/api/v1/query_range?query=workload&start=0.010&end=0.012&step=1ms",
    ] {
        let (status, body) = get(&app, path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {body}");
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["status"], "error", "{path}");
        assert_eq!(body["errorType"], "unavailable", "{path}");
        assert!(
            body["error"].as_str().unwrap().contains("failed"),
            "{path}: {body}"
        );
    }
    let (status, after) = get(&app, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(metric(&after, "ready"), 0.0);
    assert_eq!(metric(&after, "flush_errors_total"), 1.0);
    assert_eq!(metric(&after, "flushing_samples"), 0.0);
}

#[tokio::test]
async fn sampler_writes_queryable_history_that_survives_reopen() {
    let query_runtime = query_runtime();
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::open(db_config(dir.path(), 1000)).unwrap());
    let app = router(
        Arc::clone(&db),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    let shutdown_token = CancellationToken::new();
    let sampler = tokio::spawn(run_engine_metrics(
        Arc::clone(&db),
        Duration::from_millis(20),
        shutdown_token.clone(),
    ));
    let client_query = "/api/v1/query?query=tsdb_engine_http_samples_submitted_per_second";
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (_, body) = get(&app, client_query).await;
            let response: Value = serde_json::from_str(&body).unwrap();
            if response["data"]["result"][0]["value"][1] == "0" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("sampler should record a rate");
    shutdown_token.cancel();
    sampler.await.unwrap();
    let (_, scrape) = get(&app, "/metrics").await;
    assert!(metric(&scrape, "samples_accepted_total") > 0.0);
    assert_eq!(metric(&scrape, "http_samples_submitted_total"), 0.0);
    db.flush().unwrap();
    drop(app);
    drop(db);

    let app = router(
        Arc::new(Db::open(db_config(dir.path(), 1000)).unwrap()),
        ApiConfig::new(),
        QueryExecutor::new(&query_runtime),
    );
    let (status, catalog) = get(&app, "/api/v1/label/__name__/values").await;
    assert_eq!(status, StatusCode::OK);
    assert!(catalog.contains("tsdb_engine_samples_accepted_per_second"));
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64();
    let (status, body) = get(
        &app,
        &format!(
            "/api/v1/query_range?query=tsdb_engine_samples_accepted_per_second&start={}&end={now}&step=0.01",
            now - 1.0
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let response: Value = serde_json::from_str(&body).unwrap();
    let values = response["data"]["result"][0]["values"].as_array().unwrap();
    assert!(
        values
            .iter()
            .any(|point| point[1].as_str().unwrap().parse::<f64>().unwrap() > 0.0)
    );
}
