#![cfg(target_os = "linux")]

use axum::body::{Body, Bytes, to_bytes};
use axum::http::{Request, StatusCode};
use hyper::client::conn::http1::{self, SendRequest};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::task::JoinSet;
use tokio::time::{self, Instant};

const SHARDS: usize = 64;
const BATCH: usize = 250;
const PREFILL_ROUNDS: usize = 7; // 112,000 samples in identical initial history.
const BASE_MS: usize = 1_000_000;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const VERIFY_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_STAGE_RATE: usize = 512; // Requests/s. Caps a five-minute phase at 38.4 million samples.

struct Server {
    child: Child,
    log: File,
}

impl Server {
    fn start(data: &Path) -> Self {
        let log = tempfile::tempfile_in(data).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_tsdb"))
            .args(["--listen", "127.0.0.1:0", "--data-dir"])
            .arg(data)
            .args([
                "--durability",
                "written",
                "--max-buffer-samples",
                "1000",
                "--engine-metrics-interval-secs",
                "0",
                "--query-lookback-ms",
                "0",
            ])
            .env("TOKIO_WORKER_THREADS", "8")
            .env("RUST_LOG", "tsdb=info")
            .env("NO_COLOR", "1")
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log.try_clone().unwrap()))
            .spawn()
            .unwrap();
        Self { child, log }
    }

    fn logs(&self) -> String {
        use std::os::unix::fs::FileExt;
        let mut bytes = vec![0; self.log.metadata().unwrap().len() as usize];
        self.log.read_exact_at(&mut bytes, 0).unwrap();
        String::from_utf8_lossy(&bytes).into_owned()
    }

    async fn ready(&mut self) -> SocketAddr {
        time::timeout(Duration::from_secs(120), async {
            loop {
                assert!(self.child.try_wait().unwrap().is_none(), "{}", self.logs());
                if let Some(address) = self.logs().lines().find_map(|line| {
                    let (_, address) = line.rsplit_once("listening on ")?;
                    address.parse().ok()
                }) {
                    let mut http = Http::new(address);
                    let body = http.get("/readyz", REQUEST_TIMEOUT).await.unwrap();
                    assert!(body.is_empty());
                    return address;
                }
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("TSDB startup timed out: {}", self.logs()))
    }

    fn kill(&mut self) -> Instant {
        let cutoff = Instant::now();
        self.child.kill().unwrap();
        cutoff
    }

    async fn finish(&mut self, killed: bool) {
        if !killed {
            let pid = self.child.id().try_into().unwrap();
            assert!(self.child.try_wait().unwrap().is_none(), "{}", self.logs());
            // The PID belongs to our child, which has yet to be reaped.
            assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
        }
        let status = time::timeout(Duration::from_secs(120), async {
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    return status;
                }
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        if killed {
            assert_eq!(status.signal(), Some(libc::SIGKILL), "{}", self.logs());
        } else {
            assert!(status.success(), "{}", self.logs());
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Http {
    address: SocketAddr,
    sender: Option<SendRequest<Body>>,
}

impl Http {
    fn new(address: SocketAddr) -> Self {
        Self {
            address,
            sender: None,
        }
    }

    async fn request(
        &mut self,
        mut request: Request<Body>,
        expected: StatusCode,
        timeout: Duration,
    ) -> Result<Bytes, String> {
        request
            .headers_mut()
            .insert("host", self.address.to_string().parse().unwrap());
        let reply = time::timeout(timeout, async {
            if self.sender.is_none() {
                let stream = TcpStream::connect(self.address)
                    .await
                    .map_err(|e| e.to_string())?;
                stream.set_nodelay(true).map_err(|e| e.to_string())?;
                let (sender, connection) = http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| e.to_string())?;
                tokio::spawn(connection);
                self.sender = Some(sender);
            }
            let sender = self.sender.as_mut().unwrap();
            sender.ready().await.map_err(|e| e.to_string())?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|e| e.to_string())?;
            let status = response.status();
            let body = to_bytes(Body::new(response.into_body()), 16 << 20)
                .await
                .map_err(|e| e.to_string())?;
            if status != expected {
                return Err(format!("HTTP {status}: {}", String::from_utf8_lossy(&body)));
            }
            Ok(body)
        })
        .await;
        match reply {
            Ok(Ok(body)) => Ok(body),
            Ok(Err(error)) => {
                self.sender = None;
                Err(error)
            }
            Err(_) => {
                self.sender = None;
                Err("request timed out".into())
            }
        }
    }

    async fn get(&mut self, uri: &str, timeout: Duration) -> Result<Bytes, String> {
        self.request(
            Request::get(uri).body(Body::empty()).unwrap(),
            StatusCode::OK,
            timeout,
        )
        .await
    }

    async fn write(&mut self, shard: usize, round: usize) -> Result<Bytes, String> {
        let request = Request::post("/api/v1/write")
            .header(
                "content-type",
                "application/x-protobuf; proto=prometheus.WriteRequest",
            )
            .header("content-encoding", "snappy")
            .body(Body::from(payload(shard, round)))
            .unwrap();
        self.request(request, StatusCode::NO_CONTENT, REQUEST_TIMEOUT)
            .await
    }
}

fn varint(bytes: &mut Vec<u8>, mut number: usize) {
    while number >= 128 {
        bytes.push((number as u8 & 127) | 128);
        number >>= 7;
    }
    bytes.push(number as u8);
}

fn field(bytes: &mut Vec<u8>, tag: u8, value: &[u8]) {
    bytes.push(tag);
    varint(bytes, value.len());
    bytes.extend_from_slice(value);
}

fn value(shard: usize, offset: usize) -> usize {
    shard * 1_000_000 + offset
}

fn payload(shard: usize, round: usize) -> Vec<u8> {
    let mut series = Vec::with_capacity(BATCH * 17);
    for (name, value) in [
        ("__name__", "load_sample".into()),
        ("shard", shard.to_string()),
    ] {
        let mut label = Vec::new();
        field(&mut label, 0x0a, name.as_bytes());
        field(&mut label, 0x12, value.as_bytes());
        field(&mut series, 0x0a, &label);
    }
    let mut sample = Vec::with_capacity(16);
    for offset in round * BATCH..(round + 1) * BATCH {
        sample.clear();
        sample.push(0x09);
        sample.extend_from_slice(&(value(shard, offset) as f64).to_le_bytes());
        sample.push(0x10);
        varint(&mut sample, BASE_MS + offset);
        field(&mut series, 0x12, &sample);
    }
    let mut request = Vec::with_capacity(series.len() + 8);
    field(&mut request, 0x0a, &series);
    snap::raw::Encoder::new().compress_vec(&request).unwrap()
}

fn seconds(ms: usize) -> String {
    format!("{}.{:03}", ms / 1000, ms % 1000)
}

async fn prefill(address: SocketAddr) {
    let mut client = Http::new(address);
    for round in 0..PREFILL_ROUNDS {
        for shard in 0..SHARDS {
            client.write(shard, round).await.unwrap();
        }
    }
}

type Metrics = BTreeMap<String, f64>;

async fn metrics(client: &mut Http) -> Result<Metrics, String> {
    let body = client.get("/metrics", REQUEST_TIMEOUT).await?;
    Ok(String::from_utf8_lossy(&body)
        .lines()
        .filter_map(|line| {
            let (key, value) = line.strip_prefix("tsdb_engine_")?.split_once(' ')?;
            Some((key.into(), value.parse().ok()?))
        })
        .collect())
}

#[derive(Default)]
struct Writes {
    batches: Vec<BatchResult>,
    busy: usize,
    late: Vec<f64>,
}

struct BatchResult {
    slot: usize,
    started: Instant,
    completed: Instant,
    error: Option<String>,
}

#[derive(Default, Serialize)]
struct Queries {
    latency_ms: Vec<f64>,
    errors: Vec<String>,
}

async fn read_load(address: SocketAddr, start: Instant, length: Duration) -> Queries {
    let mut http = Http::new(address);
    let mut result = Queries::default();
    for index in 0..length.as_secs() as usize * 5 {
        let due = start + Duration::from_millis(100 + index as u64 * 200);
        time::sleep_until(due).await;
        if Instant::now() >= start + length {
            result.errors.push("reader fell behind the schedule".into());
            break;
        }
        let shard = index % SHARDS;
        let offset = index % 3 * 500;
        let from = seconds(BASE_MS + offset);
        let to = seconds(BASE_MS + offset + 500);
        let uri = format!(
            "/api/v1/query_range?query=load_sample%7Bshard%3D%22{shard}%22%7D&start={from}&end={to}&step=5ms"
        );
        let sent = Instant::now();
        let reply = http.get(&uri, REQUEST_TIMEOUT).await.and_then(|body| {
            let body: Value = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
            let values: Vec<_> = (0..=100).map(|i| {
                let pos = offset + i * 5;
                json!([(BASE_MS + pos) as f64 / 1000.0, value(shard, pos).to_string()])
            }).collect();
            let expected = json!([{"metric":{"__name__":"load_sample","shard":shard.to_string()},"values":values}]);
            if body["data"]["result"] != expected {
                return Err(format!("incorrect result for {uri}"));
            }
            Ok(())
        });
        match reply {
            Ok(()) => result.latency_ms.push(ms(sent.elapsed())),
            Err(error) => result.errors.push(error),
        }
    }
    result
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

struct Phase {
    address: SocketAddr,
    starts: Instant,
    duration: Duration,
    rate: usize,
    round: usize,
    inflight: AtomicUsize,
    stopped: AtomicBool,
}

struct RequestInFlight<'a>(&'a AtomicUsize);

impl<'a> RequestInFlight<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Relaxed);
        Self(count)
    }
}

impl Drop for RequestInFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

async fn producer(phase: Arc<Phase>, shard: usize) -> Writes {
    let mut http = Http::new(phase.address);
    let mut result = Writes::default();
    let mut available = phase.starts;
    let end = phase.starts + phase.duration;
    let offered = phase.rate * phase.duration.as_secs() as usize;
    for slot in (shard..offered).step_by(SHARDS) {
        // Center the slots so an empty pipeline does not start directly on a window boundary.
        let due = phase.starts + Duration::from_secs_f64((slot as f64 + 0.5) / phase.rate as f64);
        if available > due {
            result.busy += 1;
            continue;
        }
        time::sleep_until(due).await;
        if phase.stopped.load(Relaxed) {
            break;
        }
        let started = Instant::now();
        result.late.push(ms(started - due));
        if started >= end {
            continue;
        }
        let _active = RequestInFlight::new(&phase.inflight);
        let error = http.write(shard, phase.round + slot / SHARDS).await.err();
        available = Instant::now();
        result.batches.push(BatchResult {
            slot,
            started,
            completed: available,
            error,
        });
    }
    result
}

fn writers(phase: &Arc<Phase>) -> JoinSet<Writes> {
    let mut tasks = JoinSet::new();
    for shard in 0..SHARDS {
        tasks.spawn(producer(Arc::clone(phase), shard));
    }
    tasks
}

async fn collect(mut tasks: JoinSet<Writes>) -> Writes {
    let mut all = Writes::default();
    while let Some(task) = tasks.join_next().await {
        let result = task.unwrap();
        all.batches.extend(result.batches);
        all.busy += result.busy;
        all.late.extend(result.late);
    }
    all
}

fn percentiles(values: &[f64]) -> Value {
    let mut values = values.to_vec();
    values.sort_unstable_by(f64::total_cmp);
    let at = |percent: usize| {
        let rank = (values.len() * percent).div_ceil(100);
        values.get(rank.saturating_sub(1)).copied()
    };
    json!({"p50":at(50),"p95":at(95),"p99":at(99)})
}

struct Run {
    server: Server,
    data: tempfile::TempDir,
    phase: Arc<Phase>,
    writes: Writes,
    stable: bool,
    generator_limited: bool,
}

struct Benchmark {
    output: File,
    seconds: u64,
    confirmation: u64,
    max_rate: usize,
    root: std::path::PathBuf,
}

impl Benchmark {
    fn record(&mut self, event: Value) {
        serde_json::to_writer(&mut self.output, &event).unwrap();
        writeln!(self.output).unwrap();
        self.output.flush().unwrap();
    }

    async fn trial(&mut self, mixed: bool, rate: usize, seconds: u64) -> Run {
        let data = tempfile::tempdir_in(&self.root).unwrap();
        let mut server = Server::start(data.path());
        let address = server.ready().await;
        prefill(address).await;
        let before = metrics(&mut Http::new(address)).await.unwrap();
        let starts = Instant::now() + Duration::from_millis(250);
        let duration = Duration::from_secs(seconds);
        let phase = Arc::new(Phase {
            address,
            starts,
            duration,
            rate,
            round: PREFILL_ROUNDS,
            inflight: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
        });
        let reader = mixed.then(|| tokio::spawn(read_load(address, starts, duration)));
        let scraper = tokio::spawn(async move {
            let mut http = Http::new(address);
            let mut results = Vec::new();
            for second in 1..=seconds {
                time::sleep_until(starts + Duration::from_secs(second)).await;
                results.push((second, metrics(&mut http).await));
            }
            results
        });
        let writes = collect(writers(&phase)).await;
        let queries = if let Some(reader) = reader {
            reader.await.unwrap()
        } else {
            Queries::default()
        };
        let scrapes = scraper.await.unwrap();
        let after = metrics(&mut Http::new(address)).await;
        let offered = seconds as usize * rate;
        let sent = writes.batches.len();
        let limit = starts + duration;
        let ack = writes
            .batches
            .iter()
            .filter(|batch| batch.error.is_none())
            .count();
        let in_window = writes
            .batches
            .iter()
            .filter(|batch| batch.error.is_none() && batch.completed <= limit)
            .count();
        let errors: Vec<_> = writes
            .batches
            .iter()
            .filter_map(|batch| batch.error.as_deref())
            .collect();
        let latency: Vec<_> = writes
            .batches
            .iter()
            .filter(|batch| batch.error.is_none())
            .map(|batch| ms(batch.completed - batch.started))
            .collect();
        let late = percentiles(&writes.late);
        let generator_limited = late["p95"].as_f64().unwrap_or_default() > 20.0;
        let counts_ok = after.as_ref().is_ok_and(|after| {
            after["samples_accepted_total"] - before["samples_accepted_total"]
                == (ack * BATCH) as f64
                && after["samples_duplicate_total"] == before["samples_duplicate_total"]
                && after["samples_out_of_order_total"] == before["samples_out_of_order_total"]
        });
        let stable = !generator_limited
            && in_window * 100 >= offered * 99
            && errors.is_empty()
            && queries.errors.is_empty()
            && (!mixed || queries.latency_ms.len() == seconds as usize * 5)
            && counts_ok
            && scrapes.iter().all(|(_, scrape)| scrape.is_ok());
        println!(
            "{} | {} s | offered {} points/s | confirmed {:.0} points/s | write p95 {} ms | read p95 {} ms | stable {stable} | write errors {} | read errors {}",
            if mixed { "mixed" } else { "write" },
            seconds,
            rate * BATCH,
            (in_window * BATCH) as f64 / seconds as f64,
            percentiles(&latency)["p95"],
            percentiles(&queries.latency_ms)["p95"],
            errors.len(),
            queries.errors.len()
        );
        self.record(json!({
            "event":"trial", "mixed":mixed, "seconds":seconds, "batches_per_second":rate,
            "batches_offered":offered, "batches_sent":sent, "batches_acknowledged":ack,
            "batches_acknowledged_in_window":in_window, "busy_slots":writes.busy,
            "late_slots":offered-sent-writes.busy, "generator_delay_ms":late,
            "generator_limited":generator_limited, "write_errors":errors,
            "write_latency_ms":latency, "write_percentiles_ms":percentiles(&latency),
            "read_percentiles_ms":percentiles(&queries.latency_ms), "queries":queries,
            "stable":stable, "counts_ok":counts_ok, "metrics_before":before,
            "metrics_during":scrapes, "metrics_after":after
        }));
        Run {
            server,
            data,
            phase,
            writes,
            stable,
            generator_limited,
        }
    }

    async fn search(&mut self, mixed: bool) {
        let mut rate = 4.min(self.max_rate);
        let mut stable = 0;
        let mut stable_rates = Vec::new();
        let mut upper = None;
        let mut limiter = "configured rate cap";
        loop {
            let mut run = self.trial(mixed, rate, self.seconds).await;
            run.server.finish(false).await;
            if run.generator_limited {
                limiter = "generator scheduling";
                break;
            }
            if run.stable {
                stable = rate;
                stable_rates.push(rate);
                if upper.is_some() || rate == self.max_rate {
                    break;
                }
                rate = (rate * 2).min(self.max_rate);
            } else {
                upper = Some(rate);
                limiter = "unstable workload";
                if stable > 0 || rate == 1 {
                    break;
                }
                rate /= 2;
            }
        }
        if let Some(mut high) = upper {
            for _ in 0..2 {
                let middle = stable + (high - stable) / 2;
                if middle <= stable {
                    break;
                }
                let mut run = self.trial(mixed, middle, self.seconds).await;
                run.server.finish(false).await;
                if run.generator_limited {
                    limiter = "generator scheduling";
                    break;
                }
                if run.stable {
                    stable = middle;
                    stable_rates.push(middle);
                } else {
                    high = middle;
                }
                upper = Some(high);
            }
        }
        let short_stable = stable;
        stable = 0;
        while let Some(candidate) = stable_rates.pop() {
            let mut run = self.trial(mixed, candidate, self.confirmation).await;
            if run.stable {
                stable = candidate;
                self.recovery(mixed, run).await;
                break;
            }
            run.server.finish(false).await;
            limiter = if run.generator_limited {
                "generator scheduling"
            } else {
                upper = Some(candidate);
                "unstable confirmation"
            };
        }
        self.record(json!({
            "event":"summary", "mixed":mixed, "highest_short_stable_points_per_second":short_stable * BATCH,
            "confirmed_points_per_second":stable * BATCH, "unstable_points_per_second":upper.map(|n| n * BATCH),
            "limiter":limiter
        }));
        println!(
            "{} summary: confirmed {} points/s, unstable {:?}, {limiter}",
            if mixed { "mixed" } else { "write" },
            stable * BATCH,
            upper.map(|n| n * BATCH)
        );
        assert!(stable > 0, "could not confirm a stable level");
    }

    async fn recovery(&mut self, mixed: bool, mut run: Run) {
        let offered = run.phase.duration.as_secs() as usize * run.phase.rate;
        let round = run.phase.round + offered.div_ceil(SHARDS);
        let active = Arc::new(Phase {
            address: run.phase.address,
            starts: Instant::now() + Duration::from_millis(100),
            duration: Duration::from_secs(3),
            rate: run.phase.rate,
            round,
            inflight: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
        });
        let tasks = writers(&active);
        time::sleep_until(active.starts + Duration::from_secs(1)).await;
        let cutoff = time::timeout(Duration::from_secs(2), async {
            loop {
                if active.inflight.load(Relaxed) > 0 {
                    active.stopped.store(true, Relaxed);
                    return run.server.kill();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("no writes in flight");
        run.server.finish(true).await;
        // Keep the replies from requests already in flight.
        let active_writes = collect(tasks).await;
        let recovering = Instant::now();
        let mut server = Server::start(run.data.path());
        let address = server.ready().await;
        let ready_ms = ms(recovering.elapsed());
        let recovery_metrics = metrics(&mut Http::new(address)).await.unwrap();

        let active_slots = active.rate * active.duration.as_secs() as usize;
        let mut ledger = Verification::new(round + active_slots.div_ceil(SHARDS));
        for batch in &run.writes.batches {
            ledger.mark(run.phase.round, batch, true);
        }
        for batch in &active_writes.batches {
            if batch.started <= cutoff {
                ledger.mark(
                    round,
                    batch,
                    batch.error.is_none() && batch.completed <= cutoff,
                );
            }
        }
        let expected = ledger.required.iter().filter(|&&required| required).count() * BATCH;
        self.record(
            json!({"event":"restart","mixed":mixed,"rate":active.rate * BATCH,
            "ready_ms":ready_ms,"expected_acknowledged_points_including_prefill":expected,
            "post_restart_metrics":recovery_metrics}),
        );
        let observed = ledger.check(address).await;
        self.record(
            json!({"event":"verified","mixed":mixed,"verified_acknowledged_points":expected,
            "observed_points":observed,"ready_ms":ready_ms}),
        );
        println!(
            "restart in {ready_ms:.1} ms, verified {expected} acknowledged points ({observed} observed)"
        );
        server.finish(false).await;
    }
}

struct Verification {
    required: Vec<bool>,
    sent: Vec<bool>,
}

impl Verification {
    fn new(rounds: usize) -> Self {
        let mut required = vec![false; rounds * SHARDS];
        required[..PREFILL_ROUNDS * SHARDS].fill(true);
        Self {
            sent: required.clone(),
            required,
        }
    }

    fn mark(&mut self, round: usize, batch: &BatchResult, acknowledged: bool) {
        let index = round * SHARDS + batch.slot;
        self.sent[index] = true;
        self.required[index] = acknowledged;
    }

    async fn check(&self, address: SocketAddr) -> usize {
        let mut client = Http::new(address);
        let mut seen = vec![0_u16; self.required.len()];
        let extent = self.required.len() / SHARDS * BATCH;
        for start in (0..extent).step_by(1024) {
            let end = (start + 1024).min(extent);
            let uri = format!(
                "/debug/read?name=load_sample&start={}&end={}",
                BASE_MS + start,
                BASE_MS + end - 1
            );
            let body = client.get(&uri, VERIFY_TIMEOUT).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            let mut prior = [None; SHARDS];
            for series in body["data"]["result"].as_array().unwrap() {
                assert_eq!(series["metric"]["__name__"], "load_sample");
                assert_eq!(series["metric"].as_object().unwrap().len(), 2);
                let shard: usize = series["metric"]["shard"].as_str().unwrap().parse().unwrap();
                for sample in series["values"].as_array().unwrap() {
                    let offset = (sample[0].as_f64().unwrap() * 1000.0).round() as usize - BASE_MS;
                    assert!((start..end).contains(&offset));
                    assert!(
                        prior[shard].is_none_or(|previous| previous < offset),
                        "duplicate or out-of-order sample in shard {shard}"
                    );
                    prior[shard] = Some(offset);
                    assert_eq!(
                        sample[1],
                        value(shard, offset).to_string(),
                        "shard {shard}, sample {offset}"
                    );
                    let index = offset / BATCH * SHARDS + shard;
                    assert!(
                        self.sent[index],
                        "unexpected point in shard {shard}, sample {offset}"
                    );
                    seen[index] += 1;
                }
            }
        }
        for (index, (&required, &count)) in self.required.iter().zip(&seen).enumerate() {
            if required {
                assert_eq!(
                    count as usize,
                    BATCH,
                    "lost acknowledged samples from shard {} round {}",
                    index % SHARDS,
                    index / SHARDS
                );
            }
        }
        seen.into_iter().map(usize::from).sum()
    }
}

fn setting(name: &str, default: usize, limit: usize) -> usize {
    let value = std::env::var(name).map_or(default, |value| value.parse().unwrap());
    assert!(
        (1..=limit).contains(&value),
        "{name} must be between 1 and {limit}"
    );
    value
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "opt-in release load and recovery measurement"]
async fn load_limits() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/load-tests");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join(format!("run-{}.jsonl", std::process::id()));
    let output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    println!("raw results: {}", path.display());
    let mut bench = Benchmark {
        root,
        output,
        seconds: setting("TSDB_LOAD_STAGE_SECS", 30, 30) as u64,
        confirmation: setting("TSDB_LOAD_CONFIRM_SECS", 300, 300) as u64,
        max_rate: setting(
            "TSDB_LOAD_MAX_BATCHES_PER_SEC",
            MAX_STAGE_RATE,
            MAX_STAGE_RATE,
        ),
    };
    bench.record(json!({"event":"configuration","shards":SHARDS,"samples_per_batch":BATCH,
        "prefill_points":PREFILL_ROUNDS * SHARDS * BATCH,"flush_threshold":1000,
        "durability":"written","mixed_queries_per_second":5,"stage_seconds":bench.seconds,
        "confirmation_seconds":bench.confirmation,"rate_cap_points_per_second":bench.max_rate * BATCH,
        "server_workers":8,"generator_workers":4,"release_build":!cfg!(debug_assertions),
        "system":String::from_utf8_lossy(&Command::new("uname").arg("-smr").output().unwrap().stdout).trim()}));
    bench.search(false).await;
    bench.search(true).await;
}
