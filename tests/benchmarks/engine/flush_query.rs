use std::hint::black_box;
use std::time::{Duration, Instant};

use tsdb::engine::disk::wal::WalConfig;
use tsdb::model::{Matcher, MatcherOperator, Sample, TimeRange};
use tsdb::{Db, QueryContext, WriteBatch};

use super::shared::{
    bench_tempdir, enabled, no_auto_flush_db_config, seeded_labels, summarize_latencies, summary,
};

const REPETITIONS: usize = 3;

fn bench_flush() {
    let series_count = 5_000u64;
    let samples_per_series = 20u64;
    let total_samples = series_count * samples_per_series;
    let mut rates = Vec::with_capacity(REPETITIONS);
    let mut ms_list = Vec::with_capacity(REPETITIONS);

    for _ in 0..REPETITIONS {
        let dir = bench_tempdir();
        let db = Db::open(no_auto_flush_db_config(
            dir.path(),
            WalConfig::new(dir.path().join("wal")),
        ))
        .unwrap();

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

        let started = Instant::now();
        db.flush().unwrap();
        let elapsed = started.elapsed();

        rates.push(total_samples as f64 / elapsed.as_secs_f64());
        ms_list.push(elapsed.as_secs_f64() * 1e3);
    }

    let (r_lo, r_med, r_hi) = summary(rates);
    let (_, ms_med, _) = summary(ms_list);
    println!(
        "bench=db_flush samples={total_samples} median_ms={ms_med:.1} median_samples_s={r_med:.0} range=[{r_lo:.0}..{r_hi:.0}]"
    );
}

#[derive(Clone, Copy)]
enum QueryMode {
    Memory,
    Disk,
    Mixed,
}

impl QueryMode {
    fn name(self) -> &'static str {
        match self {
            Self::Memory => "db_query_mem",
            Self::Disk => "db_query_disk",
            Self::Mixed => "db_query_mixed",
        }
    }
}

fn bench_query(mode: QueryMode) {
    let dir = bench_tempdir();
    let db = Db::open(no_auto_flush_db_config(
        dir.path(),
        WalConfig::new(dir.path().join("wal")),
    ))
    .unwrap();

    let series_count = 3_000u64;
    let first_half = WriteBatch {
        series: (0..series_count)
            .map(|i| {
                let samples = (1..=30u64)
                    .map(|k| Sample::new(k * 1_000, k as f64))
                    .collect();
                (seeded_labels(i), samples)
            })
            .collect(),
    };
    let second_half = WriteBatch {
        series: (0..series_count)
            .map(|i| {
                let samples = (31..=60u64)
                    .map(|k| Sample::new(k * 1_000, k as f64))
                    .collect();
                (seeded_labels(i), samples)
            })
            .collect(),
    };

    db.write(first_half).unwrap();
    if matches!(mode, QueryMode::Mixed) {
        db.flush().unwrap();
    }
    db.write(second_half).unwrap();
    if matches!(mode, QueryMode::Disk) {
        db.flush().unwrap();
    }

    let matchers = [Matcher::new("region", "us-east-1", MatcherOperator::Equal)];
    let range = TimeRange::new(1_000, 60_000);

    // Warmup.
    for _ in 0..10 {
        let ctx = QueryContext::unlimited();
        let mut cursor = db.query(&matchers, range, &ctx).unwrap();
        while let Some((labels, samples)) = cursor.next_series().unwrap() {
            black_box((labels, samples));
        }
    }

    let mut latencies = Vec::new();
    let started = Instant::now();
    let measure = Duration::from_secs(3);
    while started.elapsed() < measure {
        let t0 = Instant::now();
        let ctx = QueryContext::unlimited();
        let mut cursor = db.query(&matchers, range, &ctx).unwrap();
        while let Some((labels, samples)) = cursor.next_series().unwrap() {
            black_box((labels, samples));
        }
        latencies.push(t0.elapsed());
    }

    let qps = latencies.len() as f64 / started.elapsed().as_secs_f64();
    let s = summarize_latencies(latencies);
    println!(
        "bench={} queries_s={qps:.1} p50_us={:.1} p95_us={:.1} p99_us={:.1}",
        mode.name(),
        s.p50_ns as f64 / 1e3,
        s.p95_ns as f64 / 1e3,
        s.p99_ns as f64 / 1e3,
    );
}

#[test]
#[ignore = "Db::flush and Db::query (mem/disk/mixed) benchmark"]
fn bench_flush_and_query() {
    if enabled("db_flush") {
        bench_flush();
    }
    for mode in [QueryMode::Memory, QueryMode::Disk, QueryMode::Mixed] {
        if enabled(mode.name()) {
            bench_query(mode);
        }
    }
}
