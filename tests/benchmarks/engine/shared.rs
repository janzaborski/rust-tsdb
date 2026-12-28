use std::num::NonZeroUsize;
use std::path::Path;
use std::time::Duration;

use snap::raw::Encoder;
use tsdb::engine::disk::wal::{Durability, ReplaySink, WalConfig};
use tsdb::model::{LabelSet, Sample, SeriesId};
use tsdb::{DbConfig, WriteBatch};

pub(crate) const METRICS: &[&str] = &[
    "http_requests_total",
    "cpu_seconds_total",
    "mem_bytes",
    "disk_io",
    "net_bytes",
];

pub(crate) const REGIONS: &[&str] = &[
    "us-east-1",
    "us-west-2",
    "eu-west-1",
    "eu-central-1",
    "ap-south-1",
    "ap-ne-1",
];

pub(crate) const ENVS: &[&str] = &["prod", "staging", "dev"];
pub(crate) const SHARD_VALUES: u64 = 128;
const SERVICES: u64 = 40;
const AZS: u64 = 24;
const VERSIONS: u64 = 8;

pub(crate) fn enabled(name: &str) -> bool {
    match std::env::var("TSDB_BENCH_FILTER") {
        Ok(filter) => name.contains(&filter),
        Err(_) => true,
    }
}

pub(crate) fn seeded_labels(i: u64) -> LabelSet {
    let az = format!("az-{}", i % AZS);
    let instance = format!("inst-{i}");
    let job = format!("job-{}", i % 10);
    let service = format!("svc-{}", (i / 3) % SERVICES);
    let shard = (i % SHARD_VALUES).to_string();
    let version = format!("v{}", (i / 7) % VERSIONS);

    LabelSet::from_sorted_pairs(&[
        ("__name__", METRICS[(i % METRICS.len() as u64) as usize]),
        ("az", &az),
        ("env", ENVS[((i / 6) % ENVS.len() as u64) as usize]),
        ("instance", &instance),
        ("job", &job),
        ("region", REGIONS[(i % REGIONS.len() as u64) as usize]),
        ("service", &service),
        ("shard", &shard),
        ("version", &version),
    ])
    .expect("sorted unique non-empty labels")
}

pub(crate) fn cold_labels(writer: usize, n: u64) -> LabelSet {
    let series = n.to_string();
    let service = format!("svc-{}", n % SERVICES);
    let shard = (n % SHARD_VALUES).to_string();
    let writer_str = writer.to_string();

    LabelSet::from_sorted_pairs(&[
        ("__name__", "load"),
        ("env", ENVS[(n % ENVS.len() as u64) as usize]),
        ("region", REGIONS[(n % REGIONS.len() as u64) as usize]),
        ("series", &series),
        ("service", &service),
        ("shard", &shard),
        ("writer", &writer_str),
    ])
    .expect("sorted unique non-empty labels")
}

pub(crate) fn batch_from_slice(labels: &[LabelSet], timestamp: u64, value: f64) -> WriteBatch {
    WriteBatch {
        series: labels
            .iter()
            .map(|l| (l.clone(), vec![Sample::new(timestamp, value)]))
            .collect(),
    }
}

/// High-watermark `DbConfig` that disables automatic flushes so write/query benchmarks
/// stay deterministic and never hit `WriteError::Overloaded`.
pub(crate) fn no_auto_flush_db_config(dir: &Path, wal_config: WalConfig) -> DbConfig {
    let huge = NonZeroUsize::new(usize::MAX / 2).unwrap();
    DbConfig::builder(dir)
        .wal_config(wal_config)
        .buffer_flush_threshold_samples(huge)
        .max_buffer_samples(huge)
        .segment_flush_interval(Duration::ZERO)
        .durability(Durability::None)
        .build()
        .unwrap()
}

/// Encodes a Prometheus Remote Write v1 (`WriteRequest`) payload compressed with Snappy.
pub(crate) fn encode_remote_write(series: &[(&LabelSet, &[Sample])]) -> Vec<u8> {
    let mut raw = Vec::with_capacity(series.len() * 192);
    let mut ts_buf = Vec::new();
    let mut lbl_buf = Vec::new();
    let mut smp_buf = Vec::new();

    for &(labels, samples) in series {
        ts_buf.clear();
        for (name, value) in labels {
            lbl_buf.clear();
            pb_bytes(&mut lbl_buf, 1, name.as_bytes());
            pb_bytes(&mut lbl_buf, 2, value.as_bytes());
            pb_bytes(&mut ts_buf, 1, &lbl_buf);
        }
        for sample in samples {
            smp_buf.clear();
            smp_buf.push(0x09); // field 1, fixed64
            smp_buf.extend_from_slice(&sample.value.to_le_bytes());
            smp_buf.push(0x10); // field 2, varint
            pb_varint(&mut smp_buf, sample.timestamp);
            pb_bytes(&mut ts_buf, 2, &smp_buf);
        }
        pb_bytes(&mut raw, 1, &ts_buf);
    }

    Encoder::new().compress_vec(&raw).unwrap()
}

fn pb_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn pb_bytes(out: &mut Vec<u8>, field: u8, bytes: &[u8]) {
    out.push((field << 3) | 2);
    pb_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

pub(crate) struct NoopSink {
    next: u64,
}

impl Default for NoopSink {
    fn default() -> Self {
        Self { next: 1 }
    }
}

impl ReplaySink for NoopSink {
    fn series(&mut self, _labels: LabelSet) -> SeriesId {
        let id = SeriesId(self.next);
        self.next += 1;
        id
    }

    fn samples(&mut self, _id: SeriesId, _samples: Vec<Sample>) {}
}

pub(crate) fn summary(mut values: Vec<f64>) -> (f64, f64, f64) {
    values.sort_by(f64::total_cmp);
    (
        values[0],
        values[values.len() / 2],
        values[values.len() - 1],
    )
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct LatencySummary {
    pub p50_ns: u128,
    pub p95_ns: u128,
    pub p99_ns: u128,
    pub p999_ns: u128,
    pub mean_ns: f64,
}

pub(crate) fn summarize_latencies(mut samples: Vec<Duration>) -> LatencySummary {
    assert!(!samples.is_empty());
    samples.sort_unstable();
    let pct = |num: usize, den: usize| samples[(samples.len() - 1) * num / den].as_nanos();
    let total_ns: u128 = samples.iter().map(Duration::as_nanos).sum();

    LatencySummary {
        p50_ns: pct(50, 100),
        p95_ns: pct(95, 100),
        p99_ns: pct(99, 100),
        p999_ns: pct(999, 1000),
        mean_ns: total_ns as f64 / samples.len() as f64,
    }
}

pub(crate) fn bench_tempdir() -> tempfile::TempDir {
    let base = std::env::var_os("TSDB_BENCH_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from("target/bench-tmp"));
    std::fs::create_dir_all(&base).unwrap();
    tempfile::tempdir_in(base).unwrap()
}
