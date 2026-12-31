use std::fmt::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

use crate::WriteError;
use crate::engine::metrics::{METRICS, Metric, Snapshot, unix_millis};
use crate::{
    Db, WriteBatch,
    model::{LabelSet, Sample},
};
use Metric::*;

pub const DEFAULT_ENGINE_METRICS_INTERVAL: Option<Duration> = Some(Duration::from_secs(10));

/// Renders a snapshot in the Prometheus text exposition format, for `/metrics`.
pub(crate) fn render_engine_metrics(snapshot: &Snapshot) -> String {
    let mut output = String::new();

    for &metric in METRICS {
        if let Some(value) = snapshot[metric as usize] {
            let (name, kind, help) = metric.descriptor();

            writeln!(
                output,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            )
            .expect("writing to String cannot fail");
        }
    }

    output
}

const RATES: &[(&str, Metric)] = &[
    ("samples_offered_per_second", Offered),
    ("samples_accepted_per_second", Accepted),
    ("samples_duplicate_per_second", Duplicate),
    ("samples_out_of_order_per_second", OutOfOrder),
    ("http_samples_submitted_per_second", ClientSamples),
    ("write_batches_per_second", Writes),
    ("write_errors_per_second", WriteErrors),
    ("queries_per_second", Queries),
    ("query_errors_per_second", QueryErrors),
    ("segment_written_bytes_per_second", SegmentWrittenBytes),
    ("wal_appended_bytes_per_second", WalAppended),
    ("wal_written_bytes_per_second", WalWritten),
    ("process_cpu_cores", Cpu),
];

const MEANS: &[(&str, Metric, Metric)] = &[
    ("write_mean_seconds", WriteTime, Writes),
    ("durability_wait_mean_seconds", WaitTime, Waits),
    ("query_mean_seconds", QueryTime, Queries),
    ("flush_mean_seconds", FlushTime, Flushes),
];

#[derive(Default)]
struct Sampler {
    previous: Option<(Instant, Snapshot)>,
    last_timestamp: Option<u64>,
}

impl Sampler {
    fn batch(&mut self, timestamp: u64, now: Instant, snapshot: Snapshot) -> Option<WriteBatch> {
        if self.last_timestamp.is_some_and(|last| timestamp <= last) {
            return None;
        }

        let mut batch = WriteBatch { series: Vec::new() };

        let mut push = |name: &str, value| {
            batch.series.push((
                LabelSet::from_pairs([("__name__", name)]).expect("metric name"),
                vec![Sample::new(timestamp, value)],
            ));
        };

        for &metric in METRICS {
            if let Some(value) = snapshot[metric as usize] {
                push(metric.descriptor().0, value);
            }
        }

        if let Some((then, previous)) = self.previous {
            let elapsed = now.duration_since(then).as_secs_f64();
            if elapsed > 0.0 {
                let delta = |metric: Metric| {
                    Some((snapshot[metric as usize]? - previous[metric as usize]?).max(0.0))
                };

                for &(name, metric) in RATES {
                    if let Some(value) = delta(metric) {
                        push(&format!("tsdb_engine_{name}"), value / elapsed);
                    }
                }

                for &(name, total, count) in MEANS {
                    if let (Some(total), Some(count)) = (delta(total), delta(count)) {
                        push(
                            &format!("tsdb_engine_{name}"),
                            if count > 0.0 { total / count } else { f64::NAN },
                        );
                    }
                }
            }
        }

        self.previous = Some((now, snapshot));
        self.last_timestamp = Some(timestamp);

        Some(batch)
    }
}

/// Periodically write engine measurements as ordinary time series until shutdown.
pub async fn run_engine_metrics(
    db: Arc<Db>,
    interval: Duration,
    shutdown_token: CancellationToken,
) {
    if interval.is_zero() {
        return;
    }

    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut sampler = Sampler::default();

    loop {
        tokio::select! {
            biased;
            _ = shutdown_token.cancelled() => break,
            _ = ticks.tick() => {}
        }

        if !db.is_running() {
            break;
        }

        let worker_db = Arc::clone(&db);

        let result = tokio::task::spawn_blocking(move || {
            let write = if worker_db.is_running() {
                let snapshot = worker_db.metric_snapshot();
                sampler
                    .batch(unix_millis(), Instant::now(), snapshot)
                    .map(|batch| worker_db.write(batch))
            } else {
                None
            };
            (sampler, write)
        })
        .await;

        match result {
            Ok((next, write)) => {
                sampler = next;
                match write {
                    Some(Ok(lsn)) => db.wait(lsn).await,
                    Some(Err(WriteError::Unavailable(_))) => break,
                    Some(Err(error)) => tracing::warn!(%error, "engine metrics write failed"),
                    None => {}
                }
            }
            Err(error) => {
                tracing::error!(%error, "engine metrics sampler stopped");
                break;
            }
        }
    }
}
