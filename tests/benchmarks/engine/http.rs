use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use tower::ServiceExt;
use tsdb::engine::disk::wal::WalConfig;
use tsdb::model::Sample;
use tsdb::{ApiConfig, Db, QueryConfig, QueryExecutor, QueryRuntime, WriteBatch, router};

use super::shared::{
    bench_tempdir, enabled, encode_remote_write, no_auto_flush_db_config, seeded_labels,
    summarize_latencies,
};

async fn run_http_remote_write() {
    let dir = bench_tempdir();
    let db = Arc::new(
        Db::open(no_auto_flush_db_config(
            dir.path(),
            WalConfig::new(dir.path().join("wal")),
        ))
        .unwrap(),
    );
    let qrt = QueryRuntime::build(&QueryConfig::new()).unwrap();
    let app = router(Arc::clone(&db), ApiConfig::new(), QueryExecutor::new(&qrt));

    let labels: Vec<_> = (0..1_000u64).map(seeded_labels).collect();
    db.write(WriteBatch {
        series: labels
            .iter()
            .map(|l| (l.clone(), vec![Sample::new(1_000, 1.0)]))
            .collect(),
    })
    .unwrap();

    let batch_size = 100usize;
    let total_reqs = 2_000usize;
    let payloads: Vec<Vec<u8>> = (0..total_reqs)
        .map(|i| {
            let start = (i * batch_size) % labels.len();
            let s = [Sample::new(2_000 + (i as u64 + 1) * 1_000, 1.0)];
            let refs: Vec<_> = labels[start..start + batch_size]
                .iter()
                .map(|l| (l, &s[..]))
                .collect();
            encode_remote_write(&refs)
        })
        .collect();

    let mut latencies = Vec::with_capacity(total_reqs);
    let mut started = Instant::now();
    for (i, body) in payloads.into_iter().enumerate() {
        if i == 200 {
            started = Instant::now();
            latencies.clear();
        }
        let t0 = Instant::now();
        let req = Request::post("/api/v1/write")
            .header(
                "content-type",
                "application/x-protobuf; proto=prometheus.WriteRequest",
            )
            .header("content-encoding", "snappy")
            .body(Body::from(body))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        latencies.push(t0.elapsed());
    }

    let elapsed = started.elapsed().as_secs_f64();
    let reqs = latencies.len();
    let s = summarize_latencies(latencies);
    println!(
        "bench=http_remote_write batch_series={batch_size} reqs_s={:.1} samples_s={:.0} p50_us={:.1} p95_us={:.1} p99_us={:.1}",
        reqs as f64 / elapsed,
        (reqs * batch_size) as f64 / elapsed,
        s.p50_ns as f64 / 1e3,
        s.p95_ns as f64 / 1e3,
        s.p99_ns as f64 / 1e3,
    );
}

async fn run_http_queries() {
    let dir = bench_tempdir();
    let db = Arc::new(
        Db::open(no_auto_flush_db_config(
            dir.path(),
            WalConfig::new(dir.path().join("wal")),
        ))
        .unwrap(),
    );
    let qrt = QueryRuntime::build(&QueryConfig::new()).unwrap();
    let app = router(Arc::clone(&db), ApiConfig::new(), QueryExecutor::new(&qrt));

    let series_count = 3_000u64;
    let first: Vec<_> = (0..series_count)
        .map(|i| {
            let samples = (1..=30u64)
                .map(|k| Sample::new(k * 1_000, k as f64))
                .collect();
            (seeded_labels(i), samples)
        })
        .collect();
    let second: Vec<_> = (0..series_count)
        .map(|i| {
            let samples = (31..=60u64)
                .map(|k| Sample::new(k * 1_000, k as f64))
                .collect();
            (seeded_labels(i), samples)
        })
        .collect();
    db.write(WriteBatch { series: first }).unwrap();
    db.flush().unwrap();
    db.write(WriteBatch { series: second }).unwrap();

    let cases = [
        (
            "http_query_instant",
            "/api/v1/query?query=http_requests_total%7Bregion%3D%22us-east-1%22%7D&time=60",
        ),
        (
            "http_query_range",
            "/api/v1/query_range?query=http_requests_total%7Bregion%3D%22us-east-1%22%7D&start=1&end=60&step=1s",
        ),
        (
            "http_query_window",
            "/api/v1/query_range?query=avg_over_time%28http_requests_total%7Bregion%3D%22us-east-1%22%7D%5B10s%5D%29&start=10&end=60&step=1s",
        ),
    ];

    for (name, uri) in cases {
        if !enabled(name) {
            continue;
        }
        // Warmup.
        for _ in 0..5 {
            let resp = app
                .clone()
                .oneshot(Request::get(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            black_box(to_bytes(resp.into_body(), usize::MAX).await.unwrap());
        }

        let mut latencies = Vec::new();
        let started = Instant::now();
        let measure = Duration::from_secs(3);
        while started.elapsed() < measure {
            let t0 = Instant::now();
            let resp = app
                .clone()
                .oneshot(Request::get(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            latencies.push(t0.elapsed());
            black_box(bytes);
        }

        let qps = latencies.len() as f64 / started.elapsed().as_secs_f64();
        let s = summarize_latencies(latencies);
        println!(
            "bench={name} queries_s={qps:.1} p50_us={:.1} p95_us={:.1} p99_us={:.1}",
            s.p50_ns as f64 / 1e3,
            s.p95_ns as f64 / 1e3,
            s.p99_ns as f64 / 1e3,
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "in-process HTTP remote_write and PromQL query benchmark"]
async fn bench_http() {
    if enabled("http_remote_write") {
        run_http_remote_write().await;
    }
    if [
        "http_query_instant",
        "http_query_range",
        "http_query_window",
    ]
    .iter()
    .any(|name| enabled(name))
    {
        run_http_queries().await;
    }
}
