use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::time::Instant;

use tsdb::engine::disk::wal::WalConfig;
use tsdb::model::{LabelSet, Sample};
use tsdb::{Db, WriteBatch};

use super::shared::{
    batch_from_slice, bench_tempdir, cold_labels, enabled, no_auto_flush_db_config, seeded_labels,
    summarize_latencies, summary,
};

const REPETITIONS: usize = 3;
const BATCH_SERIES: usize = 100;
const WARMUP_BATCHES: usize = 5_000;
const MEASURE_BATCHES: usize = 50_000;

fn bench_write_hot(threads: usize) {
    let series_per_thread = 1_000usize;
    let total_series = series_per_thread * threads;
    let labels: Arc<Vec<LabelSet>> =
        Arc::new((0..total_series as u64).map(seeded_labels).collect());

    let mut samples_rates = Vec::with_capacity(REPETITIONS);

    for _ in 0..REPETITIONS {
        let dir = bench_tempdir();
        let db = Arc::new(
            Db::open(no_auto_flush_db_config(
                dir.path(),
                WalConfig::new(dir.path().join("wal")),
            ))
            .unwrap(),
        );

        for chunk in labels.chunks(BATCH_SERIES) {
            db.write(batch_from_slice(chunk, 1_000, 1.0)).unwrap();
        }

        let run_phase = |total_batches: usize, base_ts: u64| -> (u64, std::time::Duration) {
            let per_thread = total_batches / threads;
            let barrier = Arc::new(Barrier::new(threads + 1));

            let elapsed = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..threads)
                    .map(|t| {
                        let db = Arc::clone(&db);
                        let labels = Arc::clone(&labels);
                        let barrier = Arc::clone(&barrier);
                        let start_idx = t * series_per_thread;
                        scope.spawn(move || {
                            let my_labels = &labels[start_idx..start_idx + series_per_thread];
                            let mut offset = 0usize;
                            let mut ts = base_ts;
                            barrier.wait();

                            for _ in 0..per_thread {
                                let slice = &my_labels[offset..offset + BATCH_SERIES];
                                offset += BATCH_SERIES;
                                if offset >= my_labels.len() {
                                    offset = 0;
                                    ts += 1_000;
                                }
                                black_box(db.write(batch_from_slice(slice, ts, 1.0)).unwrap());
                            }
                        })
                    })
                    .collect();

                barrier.wait();
                let started = Instant::now();
                for h in handles {
                    h.join().unwrap();
                }
                started.elapsed()
            });

            let samples = (per_thread * threads * BATCH_SERIES) as u64;
            (samples, elapsed)
        };

        black_box(run_phase(WARMUP_BATCHES, 2_000));
        let (samples, elapsed) = run_phase(MEASURE_BATCHES, 10_000_000_000);
        samples_rates.push(samples as f64 / elapsed.as_secs_f64());
    }

    let (lo, med, hi) = summary(samples_rates);
    println!(
        "bench=db_write_hot_{threads}w batch_series={BATCH_SERIES} median_samples_s={med:.0} range=[{lo:.0}..{hi:.0}]"
    );
}

fn bench_write_cold(threads: usize) {
    let series_per_thread = 10_000usize;
    let mut series_rates = Vec::with_capacity(REPETITIONS);

    for _ in 0..REPETITIONS {
        let dir = bench_tempdir();
        let db = Arc::new(
            Db::open(no_auto_flush_db_config(
                dir.path(),
                WalConfig::new(dir.path().join("wal")),
            ))
            .unwrap(),
        );

        let pools: Vec<Vec<WriteBatch>> = (0..threads)
            .map(|t| {
                (0..series_per_thread / BATCH_SERIES)
                    .map(|b| WriteBatch {
                        series: (0..BATCH_SERIES)
                            .map(|j| {
                                let id = (t * series_per_thread + b * BATCH_SERIES + j) as u64;
                                (cold_labels(t, id), vec![Sample::new(1_000, 1.0)])
                            })
                            .collect(),
                    })
                    .collect()
            })
            .collect();

        let barrier = Arc::new(Barrier::new(threads + 1));
        let elapsed = std::thread::scope(|scope| {
            let handles: Vec<_> = pools
                .into_iter()
                .map(|batches| {
                    let db = Arc::clone(&db);
                    let barrier = Arc::clone(&barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        for batch in batches {
                            black_box(db.write(batch).unwrap());
                        }
                    })
                })
                .collect();

            barrier.wait();
            let started = Instant::now();
            for h in handles {
                h.join().unwrap();
            }
            started.elapsed()
        });

        series_rates.push((threads * series_per_thread) as f64 / elapsed.as_secs_f64());
    }

    let (lo, med, hi) = summary(series_rates);
    println!(
        "bench=db_write_cold_{threads}w batch_series={BATCH_SERIES} median_series_s={med:.0} range=[{lo:.0}..{hi:.0}]"
    );
}

fn bench_write_hot_latency() {
    let dir = bench_tempdir();
    let db = Db::open(no_auto_flush_db_config(
        dir.path(),
        WalConfig::new(dir.path().join("wal")),
    ))
    .unwrap();
    let labels: Vec<_> = (0..1_000u64).map(seeded_labels).collect();

    for chunk in labels.chunks(BATCH_SERIES) {
        db.write(batch_from_slice(chunk, 1_000, 1.0)).unwrap();
    }

    let mut samples = Vec::with_capacity(5_000);
    let mut ts = 2_000u64;
    for i in 0..5_500usize {
        let start = (i * BATCH_SERIES) % labels.len();
        if start == 0 {
            ts += 1_000;
        }
        let batch = batch_from_slice(&labels[start..start + BATCH_SERIES], ts, 1.0);
        let started = Instant::now();
        black_box(db.write(batch).unwrap());
        if i >= 500 {
            samples.push(started.elapsed());
        }
    }

    let s = summarize_latencies(samples);
    println!(
        "bench=db_write_hot_latency batch_series={BATCH_SERIES} p50_us={:.1} p95_us={:.1} p99_us={:.1} p999_us={:.1} mean_us={:.1}",
        s.p50_ns as f64 / 1e3,
        s.p95_ns as f64 / 1e3,
        s.p99_ns as f64 / 1e3,
        s.p999_ns as f64 / 1e3,
        s.mean_ns / 1e3,
    );
}

#[test]
#[ignore = "Db::write hot/cold throughput and latency benchmark"]
fn bench_db_write() {
    if enabled("db_write_hot_1w") {
        bench_write_hot(1);
    }
    if enabled("db_write_hot_8w") {
        bench_write_hot(8);
    }
    if enabled("db_write_cold_1w") {
        bench_write_cold(1);
    }
    if enabled("db_write_cold_8w") {
        bench_write_cold(8);
    }
    if enabled("db_write_hot_latency") {
        bench_write_hot_latency();
    }
}
