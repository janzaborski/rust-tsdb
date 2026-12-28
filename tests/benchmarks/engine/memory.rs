use std::hint::black_box;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use tower::ServiceExt;
use tsdb::engine::disk::wal::WalConfig;
use tsdb::model::{Matcher, MatcherOperator, Sample, TimeRange};
use tsdb::{
    ApiConfig, Db, QueryConfig, QueryContext, QueryExecutor, QueryRuntime, WriteBatch, router,
};

use crate::shared::{
    bench_tempdir, cold_labels, enabled, encode_remote_write, no_auto_flush_db_config,
    seeded_labels,
};

fn quiet_wal_config(dir: &std::path::Path) -> WalConfig {
    let cap = NonZeroUsize::new(32 << 20).unwrap();
    WalConfig::builder(dir.join("wal"))
        .buffer_capacity(cap)
        .flush_threshold(cap)
        .flush_interval(Duration::from_secs(3600))
        .sync_interval(Duration::from_secs(3600))
        .build()
        .unwrap()
}

fn bench_db_footprint() {
    let series_count = 100_000usize;
    let labels: Vec<_> = (0..series_count as u64).map(seeded_labels).collect();
    let dir = bench_tempdir();
    let cfg = no_auto_flush_db_config(dir.path(), quiet_wal_config(dir.path()));

    let before = crate::live_bytes();
    let db = Db::open(cfg).unwrap();
    for chunk in labels.chunks(1000) {
        let batch = WriteBatch {
            series: chunk
                .iter()
                .map(|l| (l.clone(), vec![Sample::new(1_000, 1.0)]))
                .collect(),
        };
        db.write(batch).unwrap();
    }
    let buffered_bytes = crate::live_bytes() - before;

    db.flush().unwrap();
    let flushed_bytes = crate::live_bytes() - before;
    black_box(&db);

    println!(
        "mem target=db_footprint series={series_count} buffered_live_bytes={buffered_bytes} buffered_bytes_per_series={:.2} flushed_live_bytes={flushed_bytes} flushed_bytes_per_series={:.2}",
        buffered_bytes as f64 / series_count as f64,
        flushed_bytes as f64 / series_count as f64,
    );
}

fn bench_write_hot_allocs() {
    let dir = bench_tempdir();
    let db = Db::open(no_auto_flush_db_config(
        dir.path(),
        quiet_wal_config(dir.path()),
    ))
    .unwrap();
    let labels: Vec<_> = (0..1_000u64).map(seeded_labels).collect();

    // Seed all series and warm thread-local WAL scratch + WalBuffer.
    for chunk in labels.chunks(100) {
        let batch = WriteBatch {
            series: chunk
                .iter()
                .map(|l| (l.clone(), vec![Sample::new(1_000, 1.0)]))
                .collect(),
        };
        db.write(batch).unwrap();
    }

    let batches = 500usize;
    let prebuilt: Vec<WriteBatch> = (0..batches)
        .map(|i| {
            let start = (i * 100) % labels.len();
            let ts = 2_000 + (i as u64 + 1) * 1_000;
            WriteBatch {
                series: labels[start..start + 100]
                    .iter()
                    .map(|l| (l.clone(), vec![Sample::new(ts, 1.0)]))
                    .collect(),
            }
        })
        .collect();

    let (_, stats) = crate::measure_allocs(|| {
        for batch in prebuilt {
            black_box(db.write(batch).unwrap());
        }
    });

    let samples = (batches * 100) as f64;
    println!(
        "alloc target=db_write_hot batches={batches} allocs_per_batch={:.2} bytes_per_batch={:.1} allocs_per_sample={:.2} bytes_per_sample={:.1}",
        stats.allocs as f64 / batches as f64,
        stats.bytes as f64 / batches as f64,
        stats.allocs as f64 / samples,
        stats.bytes as f64 / samples,
    );
}

fn bench_write_cold_allocs() {
    let dir = bench_tempdir();
    let db = Db::open(no_auto_flush_db_config(
        dir.path(),
        quiet_wal_config(dir.path()),
    ))
    .unwrap();

    // Warm up one dummy write.
    db.write(WriteBatch {
        series: vec![(seeded_labels(0), vec![Sample::new(1_000, 1.0)])],
    })
    .unwrap();

    let batches = 100usize;
    let prebuilt: Vec<WriteBatch> = (0..batches)
        .map(|b| WriteBatch {
            series: (0..100u64)
                .map(|j| {
                    let id = (b * 100) as u64 + j;
                    (cold_labels(0, id), vec![Sample::new(2_000, 1.0)])
                })
                .collect(),
        })
        .collect();

    let (_, stats) = crate::measure_allocs(|| {
        for batch in prebuilt {
            black_box(db.write(batch).unwrap());
        }
    });

    let series = (batches * 100) as f64;
    println!(
        "alloc target=db_write_cold series={} allocs_per_series={:.2} bytes_per_series={:.1} live_bytes_per_series={:.1}",
        batches * 100,
        stats.allocs as f64 / series,
        stats.bytes as f64 / series,
        stats.live_delta as f64 / series,
    );
}

fn bench_flush_and_query_allocs() {
    let dir = bench_tempdir();
    let db = Db::open(no_auto_flush_db_config(
        dir.path(),
        quiet_wal_config(dir.path()),
    ))
    .unwrap();

    let series_count = 3_000u64;
    let samples_per_series = 20u64;
    let batch = WriteBatch {
        series: (0..series_count)
            .map(|i| {
                let samples = (0..samples_per_series)
                    .map(|k| Sample::new((k + 1) * 1_000, k as f64))
                    .collect();
                (seeded_labels(i), samples)
            })
            .collect(),
    };
    db.write(batch).unwrap();

    let matchers = [Matcher::new("region", "us-east-1", MatcherOperator::Equal)];
    let range = TimeRange::new(0, 60_000);

    // Warmup query.
    black_box(
        db.query(&matchers, range, &QueryContext::unlimited())
            .unwrap(),
    );

    let queries = 50usize;
    let (_, mem_q) = crate::measure_allocs(|| {
        for _ in 0..queries {
            black_box(
                db.query(&matchers, range, &QueryContext::unlimited())
                    .unwrap(),
            );
        }
    });
    println!(
        "alloc target=db_query_mem queries={queries} allocs_per_query={:.1} bytes_per_query={:.1}",
        mem_q.allocs as f64 / queries as f64,
        mem_q.bytes as f64 / queries as f64,
    );

    let (_, flush_stats) = crate::measure_allocs(|| {
        db.flush().unwrap();
    });
    let total_samples = (series_count * samples_per_series) as f64;
    println!(
        "alloc target=db_flush samples={} allocs={} bytes={} allocs_per_sample={:.2} bytes_per_sample={:.1}",
        series_count * samples_per_series,
        flush_stats.allocs,
        flush_stats.bytes,
        flush_stats.allocs as f64 / total_samples,
        flush_stats.bytes as f64 / total_samples,
    );

    let (_, disk_q) = crate::measure_allocs(|| {
        for _ in 0..queries {
            black_box(
                db.query(&matchers, range, &QueryContext::unlimited())
                    .unwrap(),
            );
        }
    });
    println!(
        "alloc target=db_query_disk queries={queries} allocs_per_query={:.1} bytes_per_query={:.1}",
        disk_q.allocs as f64 / queries as f64,
        disk_q.bytes as f64 / queries as f64,
    );
}

fn bench_http_allocs() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let dir = bench_tempdir();
        let db = Arc::new(
            Db::open(no_auto_flush_db_config(
                dir.path(),
                quiet_wal_config(dir.path()),
            ))
            .unwrap(),
        );
        let qrt = QueryRuntime::build(
            &QueryConfig::builder()
                .query_threads(NonZeroUsize::MIN)
                .build(),
        )
        .unwrap();
        let app = router(Arc::clone(&db), ApiConfig::new(), QueryExecutor::new(&qrt));

        let labels: Vec<_> = (0..1_000u64).map(seeded_labels).collect();
        let seed_samples: Vec<_> = (1..=30u64)
            .map(|k| Sample::new(k * 1_000, k as f64))
            .collect();
        db.write(WriteBatch {
            series: labels
                .iter()
                .map(|l| (l.clone(), seed_samples.clone()))
                .collect(),
        })
        .unwrap();

        let writes = 100usize;
        let payloads: Vec<Vec<u8>> = (0..writes)
            .map(|i| {
                let start = (i * 100) % labels.len();
                let s = [Sample::new(40_000 + (i as u64 + 1) * 1_000, 1.5)];
                let refs: Vec<_> = labels[start..start + 100]
                    .iter()
                    .map(|l| (l, &s[..]))
                    .collect();
                encode_remote_write(&refs)
            })
            .collect();

        // Warmup HTTP write & query paths.
        let warm_req = Request::post("/api/v1/write")
            .header(
                "content-type",
                "application/x-protobuf; proto=prometheus.WriteRequest",
            )
            .header("content-encoding", "snappy")
            .body(Body::from(encode_remote_write(&[(
                &labels[0],
                &[Sample::new(35_000, 1.0)][..],
            )])))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(warm_req).await.unwrap().status(),
            StatusCode::NO_CONTENT
        );

        let query_uri =
            "/api/v1/query_range?query=http_requests_total%7Bregion%3D%22us-east-1%22%7D&start=1&end=30&step=1s";
        let warm_q = app
            .clone()
            .oneshot(Request::get(query_uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(warm_q.status(), StatusCode::OK);
        black_box(to_bytes(warm_q.into_body(), usize::MAX).await.unwrap());

        let write_stats = measure_async_allocs(async {
            for body in payloads {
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
            }
        })
        .await;
        println!(
            "alloc target=http_remote_write reqs={writes} allocs_per_req={:.1} bytes_per_req={:.1}",
            write_stats.allocs as f64 / writes as f64,
            write_stats.bytes as f64 / writes as f64,
        );

        let queries = 50usize;
        let query_stats = measure_async_allocs(async {
            for _ in 0..queries {
                let resp = app
                    .clone()
                    .oneshot(Request::get(query_uri).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                black_box(to_bytes(resp.into_body(), usize::MAX).await.unwrap());
            }
        })
        .await;
        println!(
            "alloc target=http_query_range queries={queries} allocs_per_query={:.1} bytes_per_query={:.1}",
            query_stats.allocs as f64 / queries as f64,
            query_stats.bytes as f64 / queries as f64,
        );
    });
}

async fn measure_async_allocs<F: std::future::Future<Output = ()>>(fut: F) -> crate::AllocStats {
    let live_before = crate::live_bytes();
    let count_before = crate::alloc_count();
    let bytes_before = crate::alloc_bytes();

    fut.await;

    crate::AllocStats {
        live_delta: crate::live_bytes() - live_before,
        allocs: crate::alloc_count() - count_before,
        bytes: crate::alloc_bytes() - bytes_before,
    }
}

#[test]
#[ignore = "live-heap and hot-path allocation churn benchmark"]
fn bench_engine_memory() {
    if enabled("db_footprint") {
        bench_db_footprint();
    }
    if enabled("db_write_hot") {
        bench_write_hot_allocs();
    }
    if enabled("db_write_cold") {
        bench_write_cold_allocs();
    }
    if enabled("flush_query") {
        bench_flush_and_query_allocs();
    }
    if enabled("http") {
        bench_http_allocs();
    }
}
