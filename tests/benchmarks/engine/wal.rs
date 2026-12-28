use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use tsdb::engine::disk::wal::{Durability, Wal, WalConfig, format::segment};
use tsdb::model::{Sample, SeriesId};

use super::shared::{
    NoopSink, bench_tempdir, enabled, seeded_labels, summarize_latencies, summary,
};

const REPETITIONS: usize = 3;
const WARMUP_RECORDS: usize = 10_000;
const MEASURE_RECORDS: usize = 100_000;

fn bench_append_throughput(threads: usize) {
    let mut recs_rates = Vec::with_capacity(REPETITIONS);
    let mut mb_rates = Vec::with_capacity(REPETITIONS);

    let batch: Vec<(SeriesId, [Sample; 1])> = (1..=100u64)
        .map(|id| (SeriesId(id), [Sample::new(1_000, id as f64)]))
        .collect();
    let batch = Arc::new(batch);

    for _ in 0..REPETITIONS {
        let dir = bench_tempdir();
        let wal = Wal::open(WalConfig::new(dir.path()), &mut NoopSink::default()).unwrap();

        let run_phase = |total_records: usize| -> (u64, u64, Duration) {
            let per_thread = total_records / threads;
            let barrier = Arc::new(Barrier::new(threads + 1));
            let start_lsn = wal.current_lsn().0;

            let elapsed = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..threads)
                    .map(|_| {
                        let writer = wal.writer();
                        let batch = Arc::clone(&batch);
                        let barrier = Arc::clone(&barrier);
                        scope.spawn(move || {
                            barrier.wait();
                            for _ in 0..per_thread {
                                black_box(
                                    writer
                                        .append_samples(batch.iter().map(|(id, s)| (*id, &s[..])))
                                        .unwrap(),
                                );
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

            let recs = (per_thread * threads) as u64;
            let bytes = wal.current_lsn().0 - start_lsn;
            (recs, bytes, elapsed)
        };

        black_box(run_phase(WARMUP_RECORDS));
        let (recs, bytes, elapsed) = run_phase(MEASURE_RECORDS);
        let secs = elapsed.as_secs_f64();
        recs_rates.push(recs as f64 / secs);
        mb_rates.push(bytes as f64 / (1024.0 * 1024.0) / secs);

        wal.close().unwrap();
    }

    let (r_lo, r_med, r_hi) = summary(recs_rates);
    let (m_lo, m_med, m_hi) = summary(mb_rates);
    println!(
        "bench=wal_append_{threads}w median_recs_s={r_med:.0} recs_range=[{r_lo:.0}..{r_hi:.0}] median_mb_s={m_med:.1} mb_range=[{m_lo:.1}..{m_hi:.1}]"
    );
}

fn bench_written_latency(tasks: usize) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(tasks.min(4))
        .enable_all()
        .build()
        .unwrap();

    let dir = bench_tempdir();
    let wal = Wal::open(WalConfig::new(dir.path()), &mut NoopSink::default()).unwrap();

    let samples = rt.block_on(async {
        let iters_per_task = 1_000usize;
        let mut handles = Vec::with_capacity(tasks);
        for t in 0..tasks {
            let writer = wal.writer();
            handles.push(tokio::spawn(async move {
                let mut lat = Vec::with_capacity(iters_per_task);
                let sample = [Sample::new(1_000, t as f64)];
                for i in 0..iters_per_task + 100 {
                    let started = Instant::now();
                    let lsn = writer
                        .append_samples([(SeriesId(t as u64 + 1), &sample[..])])
                        .unwrap();
                    writer.wait(lsn, Durability::Written).await;
                    if i >= 100 {
                        lat.push(started.elapsed());
                    }
                }
                lat
            }));
        }

        let mut all = Vec::with_capacity(tasks * iters_per_task);
        for h in handles {
            all.extend(h.await.unwrap());
        }
        all
    });

    wal.close().unwrap();
    let s = summarize_latencies(samples);
    println!(
        "bench=wal_written_latency_{tasks}t p50_us={:.1} p95_us={:.1} p99_us={:.1} p999_us={:.1} mean_us={:.1}",
        s.p50_ns as f64 / 1e3,
        s.p95_ns as f64 / 1e3,
        s.p99_ns as f64 / 1e3,
        s.p999_ns as f64 / 1e3,
        s.mean_ns / 1e3,
    );
}

fn bench_replay() {
    let dir = bench_tempdir();
    let labels: Vec<_> = (0..1_000u64).map(seeded_labels).collect();
    let wal = Wal::open(WalConfig::new(dir.path()), &mut NoopSink::default()).unwrap();
    let w = wal.writer();

    for (i, l) in labels.iter().enumerate() {
        let id = SeriesId(i as u64 + 1);
        w.append([(id, l)], [(id, &[Sample::new(1_000, 1.0)][..])])
            .unwrap();
    }
    for round in 0..2_000u64 {
        let ts = 2_000 + round * 1_000;
        let sample = [Sample::new(ts, round as f64)];
        let start = ((round as usize) * 100) % labels.len();
        w.append_samples((start..start + 100).map(|i| (SeriesId(i as u64 + 1), &sample[..])))
            .unwrap();
    }
    let total_bytes = wal.current_lsn().0;
    wal.close().unwrap();

    let max_data_id = segment::list_wal_segments(dir.path())
        .unwrap()
        .last()
        .unwrap()
        .id;

    let mut mb_rates = Vec::with_capacity(REPETITIONS);
    for _ in 0..REPETITIONS {
        let started = Instant::now();
        let wal = Wal::open(WalConfig::new(dir.path()), &mut NoopSink::default()).unwrap();
        let elapsed = started.elapsed();
        black_box(wal.recovery().records);
        wal.close().unwrap();

        // Remove the empty segment created by Wal::open so every repetition is identical.
        for seg in segment::list_wal_segments(dir.path()).unwrap() {
            if seg.id > max_data_id {
                std::fs::remove_file(seg.path).unwrap();
            }
        }
        mb_rates.push(total_bytes as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64());
    }

    let (lo, med, hi) = summary(mb_rates);
    println!("bench=wal_replay bytes={total_bytes} median_mb_s={med:.1} range=[{lo:.1}..{hi:.1}]");
}

#[test]
#[ignore = "WAL subsystem throughput, latency, and replay benchmark"]
fn bench_wal() {
    if enabled("wal_append_1w") {
        bench_append_throughput(1);
    }
    if enabled("wal_append_8w") {
        bench_append_throughput(8);
    }
    if enabled("wal_written_latency_1t") {
        bench_written_latency(1);
    }
    if enabled("wal_written_latency_8t") {
        bench_written_latency(8);
    }
    if enabled("wal_replay") {
        bench_replay();
    }
}
