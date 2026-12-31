#![cfg(unix)]

use axum::{
    body::{Body, Bytes, to_bytes},
    http::{Request, StatusCode},
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;
use tempfile::{NamedTempFile, TempDir};
use tokio::{net::TcpStream, time};
use tsdb::engine::disk::wal::format::{
    record::{RecordHeader, RecordKind},
    segment::{WalSegmentInfo, list_wal_segments, wal_segment_file_name},
};

const PROCESS_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_TIMEOUT: Duration = Duration::from_secs(3);
const POLL_INTERVAL: Duration = Duration::from_millis(10);

struct Server {
    child: Child,
    log: NamedTempFile,
}

impl Server {
    fn spawn(data: &Path, threshold: usize, durability: &str) -> Self {
        Self::spawn_with_args(data, threshold, durability, &[])
    }

    fn spawn_with_args(data: &Path, threshold: usize, durability: &str, extra: &[&str]) -> Self {
        let log = tempfile::Builder::new()
            .prefix("server-")
            .tempfile_in(data)
            .unwrap();
        let stdout = log.reopen().unwrap();
        let stderr = stdout.try_clone().unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_tsdb"))
            .args(["--listen", "127.0.0.1:0", "--data-dir"])
            .arg(data)
            .args([
                "--buffer-flush-threshold-samples",
                &threshold.to_string(),
                "--durability",
                durability,
                "--engine-metrics-interval",
                "none",
            ])
            .args(extra)
            .env("RUST_LOG", "tsdb=info")
            .env("NO_COLOR", "1")
            .env("TOKIO_WORKER_THREADS", "2")
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .spawn()
            .unwrap();
        Self { child, log }
    }

    fn logs(&self) -> String {
        String::from_utf8_lossy(&fs::read(self.log.path()).unwrap()).into_owned()
    }

    async fn ready(&mut self) -> SocketAddr {
        time::timeout(PROCESS_TIMEOUT, async {
            loop {
                self.assert_running();
                if let Some(address) = self.logs().lines().find_map(|line| {
                    let (_, address) = line.rsplit_once("listening on ")?;
                    address.parse().ok()
                }) {
                    let (status, _) = self.request(address, get("/readyz")).await;
                    assert_eq!(status, StatusCode::OK, "{}", self.logs());
                    return address;
                }
                time::sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("TSDB startup timed out\n{}", self.logs()))
    }

    fn assert_running(&mut self) {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!("TSDB exited with {status}\n{}", self.logs());
        }
    }

    async fn exit(&mut self) -> ExitStatus {
        time::timeout(PROCESS_TIMEOUT, async {
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    return status;
                }
                time::sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("TSDB exit timed out\n{}", self.logs()))
    }

    async fn crash(&mut self) {
        self.assert_running();
        self.child.kill().unwrap();
        assert_eq!(
            self.exit().await.signal(),
            Some(libc::SIGKILL),
            "{}",
            self.logs()
        );
    }

    async fn shutdown(&mut self) {
        self.assert_running();
        // The PID belongs to our child, which has yet to be reaped.
        let result = unsafe { libc::kill(self.child.id().try_into().unwrap(), libc::SIGTERM) };
        assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
        assert!(self.exit().await.success(), "{}", self.logs());
    }

    async fn request(
        &self,
        address: SocketAddr,
        mut request: Request<Body>,
    ) -> (StatusCode, Bytes) {
        request
            .headers_mut()
            .insert("host", address.to_string().parse().unwrap());
        let result = time::timeout(HTTP_TIMEOUT, async {
            let stream = TcpStream::connect(address).await?;
            let (mut client, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
            tokio::spawn(connection);
            let response = client.send_request(request).await?;
            let status = response.status();
            let body = to_bytes(Body::new(response.into_body()), 1 << 20).await?;
            Ok::<_, Box<dyn std::error::Error>>((status, body))
        })
        .await;
        match result {
            Ok(Ok(response)) => response,
            Ok(Err(err)) => panic!("TSDB request failed: {err}\n{}", self.logs()),
            Err(_) => panic!("TSDB request timed out\n{}", self.logs()),
        }
    }

    async fn write(&self, address: SocketAddr, body: Value) {
        let request = Request::post("/debug/write_json")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let (status, body) = self.request(address, request).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body:?}\n{}", self.logs());
    }

    async fn history(&self, address: SocketAddr, expected: Value) {
        let (status, body) = self.request(address, get("/debug/read")).await;
        assert_eq!(status, StatusCode::OK, "{body:?}");
        let mut response: Value = serde_json::from_slice(&body).unwrap();
        response["data"]["result"]
            .as_array_mut()
            .unwrap()
            .sort_by_key(|series| series["metric"]["host"].as_str().unwrap().to_owned());
        assert_eq!(
            response,
            json!({
                "status":"success",
                "data":{"resultType":"matrix","result":expected}
            })
        );
    }

    async fn metric(&self, address: SocketAddr, name: &str) -> u64 {
        let (status, body) = self.request(address, get("/metrics")).await;
        assert_eq!(status, StatusCode::OK, "{body:?}");
        let prefix = format!("tsdb_engine_{name} ");
        std::str::from_utf8(&body)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("missing metric {name}"))
            .parse()
            .unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn get(path: &str) -> Request<Body> {
    Request::get(path).body(Body::empty()).unwrap()
}

fn input(host: &str, samples: &[(u64, i32)]) -> Value {
    let samples: Vec<_> = samples.iter().map(|(t, v)| json!({"t":t,"v":v})).collect();
    json!({"labels":{"__name__":"temperature","host":host},"samples":samples})
}

fn output(host: &str, values: Value) -> Value {
    json!({"metric":{"__name__":"temperature","host":host},"values":values})
}

fn data_segments(data: &Path) -> usize {
    fs::read_dir(data)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "seg"))
        .count()
}

fn active_wal(data: &Path) -> WalSegmentInfo {
    list_wal_segments(&data.join("wal")).unwrap().pop().unwrap()
}

/// Polls until `condition` holds, failing after a few seconds. The server flushes
/// in the background, so a write is acknowledged before its flush has happened.
async fn eventually(what: &str, condition: impl Fn() -> bool) {
    time::timeout(PROCESS_TIMEOUT, async {
        while !condition() {
            time::sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[tokio::test]
async fn acknowledged_writes_recover_from_wal_alone_after_sigkill() {
    let dir = TempDir::new().unwrap();
    let data = dir.path();
    let mut server = Server::spawn(data, 100, "written");
    let address = server.ready().await;
    server
        .write(
            address,
            json!([input("a", &[(1000, 7)]), input("b", &[(1000, 9)])]),
        )
        .await;
    server
        .write(
            address,
            json!([input("a", &[(2000, 8)]), input("b", &[(3000, 10)])]),
        )
        .await;
    server.crash().await;
    assert_eq!(data_segments(data), 0);
    assert!(fs::metadata(active_wal(data).path).unwrap().len() > 0);

    let mut recovered = Server::spawn(data, 100, "written");
    let address = recovered.ready().await;
    recovered
        .history(
            address,
            json!([
                output("a", json!([[1.0, "7"], [2.0, "8"]])),
                output("b", json!([[1.0, "9"], [3.0, "10"]]))
            ]),
        )
        .await;
    assert_eq!(recovered.metric(address, "wal_recovered_samples").await, 4);
    recovered.shutdown().await;
}

#[tokio::test]
async fn retention_cleans_up_after_replay_and_preserves_a_mixed_segment() {
    let dir = TempDir::new().unwrap();
    let data = dir.path();
    let mut server = Server::spawn(data, 100, "written");
    let address = server.ready().await;
    server
        .write(address, json!([input("a", &[(1000, 1)])]))
        .await;
    server.shutdown().await;
    assert_eq!(data_segments(data), 1);

    let mut server = Server::spawn(data, 100, "written");
    let address = server.ready().await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    server
        .write(address, json!([input("a", &[(2000, 2), (now * 1000, 3)])]))
        .await;
    server.crash().await;
    assert_eq!(data_segments(data), 1);

    let expected = json!([output("a", json!([[now as f64, "3"]]))]);
    for deleted in [1, 0] {
        let mut recovered = Server::spawn_with_args(data, 100, "written", &["--retention", "7d"]);
        let address = recovered.ready().await;
        recovered.history(address, expected.clone()).await;
        assert_eq!(data_segments(data), 1);
        assert_eq!(
            recovered
                .metric(address, "retention_deleted_segments_total")
                .await,
            deleted
        );
        recovered.shutdown().await;
    }

    // A replay consisting only of expired samples creates a segment that must
    // be collected before the server becomes ready, even without new writes.
    let mut server = Server::spawn_with_args(data, 100, "written", &["--retention", "7d"]);
    let address = server.ready().await;
    server
        .write(address, json!([input("b", &[(3000, 4)])]))
        .await;
    server.crash().await;
    let mut recovered = Server::spawn_with_args(data, 100, "written", &["--retention", "7d"]);
    let address = recovered.ready().await;
    assert_eq!(data_segments(data), 1);
    assert_eq!(
        recovered
            .metric(address, "retention_deleted_segments_total")
            .await,
        1
    );
    recovered.history(address, expected).await;
    let (status, body) = recovered
        .request(address, get("/api/v1/label/host/values"))
        .await;
    assert_eq!(status, StatusCode::OK);
    let catalog: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(catalog["data"], json!(["a"]));

    // The returning series needs a fresh WAL label record before its first flush.
    recovered
        .write(address, json!([input("b", &[(now * 1000, 5)])]))
        .await;
    recovered.crash().await;
    assert_eq!(data_segments(data), 1);
    let mut recovered = Server::spawn_with_args(data, 100, "written", &["--retention", "7d"]);
    let address = recovered.ready().await;
    recovered
        .history(
            address,
            json!([
                output("a", json!([[now as f64, "3"]])),
                output("b", json!([[now as f64, "5"]]))
            ]),
        )
        .await;
    recovered.shutdown().await;
}

async fn recover_across_flush(restore_old_wal: bool) {
    let dir = TempDir::new().unwrap();
    let data = dir.path();
    let mut server = Server::spawn(data, 2, "written");
    let address = server.ready().await;
    server
        .write(address, json!([input("a", &[(1000, 7)])]))
        .await;
    let old = active_wal(data);
    let old_bytes = fs::read(&old.path).unwrap();
    assert!(!old_bytes.is_empty());
    server
        .write(address, json!([input("a", &[(2000, 8)])]))
        .await;
    eventually("the flush and the removal of the old WAL", || {
        data_segments(data) == 1 && !old.path.exists()
    })
    .await;
    server
        .write(address, json!([input("a", &[(3000, 9)])]))
        .await;
    server.crash().await;
    assert_eq!(data_segments(data), 1);
    assert!(active_wal(data).id > old.id);

    if restore_old_wal {
        fs::write(old.path, old_bytes).unwrap();
    }
    let mut recovered = Server::spawn(data, 2, "written");
    let address = recovered.ready().await;
    recovered
        .history(
            address,
            json!([output("a", json!([[1.0, "7"], [2.0, "8"], [3.0, "9"]]))]),
        )
        .await;
    assert_eq!(recovered.metric(address, "wal_recovered_samples").await, 1);
    recovered
        .write(address, json!([input("a", &[(4000, 10)])]))
        .await;
    recovered.crash().await;

    let mut reopened = Server::spawn(data, 2, "written");
    let address = reopened.ready().await;
    reopened
        .history(
            address,
            json!([output(
                "a",
                json!([[1.0, "7"], [2.0, "8"], [3.0, "9"], [4.0, "10"]])
            )]),
        )
        .await;
    reopened.shutdown().await;
}

#[tokio::test]
async fn recovery_merges_committed_segments_and_wal() {
    recover_across_flush(false).await;
}

#[tokio::test]
async fn recovery_skips_wal_samples_already_in_committed_segments() {
    recover_across_flush(true).await;
}

#[tokio::test]
async fn incomplete_wal_tail_preserves_the_acknowledged_prefix() {
    let dir = TempDir::new().unwrap();
    let data = dir.path();
    let mut server = Server::spawn(data, 100, "written");
    let address = server.ready().await;
    server
        .write(address, json!([input("a", &[(1000, 7), (2000, 8)])]))
        .await;
    server.crash().await;

    let mut file = OpenOptions::new()
        .append(true)
        .open(active_wal(data).path)
        .unwrap();
    let payload = [0; 8];
    let header = RecordHeader::for_payload(RecordKind::Write, &payload).encode();
    let partial = &payload[..3];
    file.write_all(&header).unwrap();
    file.write_all(partial).unwrap();
    drop(file);

    let mut recovered = Server::spawn(data, 100, "written");
    let address = recovered.ready().await;
    recovered
        .history(
            address,
            json!([output("a", json!([[1.0, "7"], [2.0, "8"]]))]),
        )
        .await;
    assert_eq!(recovered.metric(address, "wal_recovered_samples").await, 2);
    assert_eq!(
        recovered.metric(address, "wal_truncated_bytes").await,
        (header.len() + partial.len()) as u64
    );
    recovered
        .write(address, json!([input("a", &[(3000, 9)])]))
        .await;
    recovered.crash().await;

    let mut reopened = Server::spawn(data, 100, "written");
    let address = reopened.ready().await;
    reopened
        .history(
            address,
            json!([output("a", json!([[1.0, "7"], [2.0, "8"], [3.0, "9"]]))]),
        )
        .await;
    assert_eq!(reopened.metric(address, "wal_truncated_bytes").await, 0);
    reopened.shutdown().await;
}

#[tokio::test]
async fn corruption_in_an_older_wal_file_prevents_startup() {
    let dir = TempDir::new().unwrap();
    let data = dir.path();
    let mut server = Server::spawn(data, 100, "written");
    let address = server.ready().await;
    server
        .write(address, json!([input("a", &[(1000, 7)])]))
        .await;
    server.crash().await;

    let old = active_wal(data);
    let mut bytes = fs::read(&old.path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(old.path, bytes).unwrap();
    File::create_new(data.join("wal").join(wal_segment_file_name(old.id.next()))).unwrap();

    let mut broken = Server::spawn(data, 100, "written");
    assert_eq!(broken.exit().await.code(), Some(1), "{}", broken.logs());
    let logs = broken.logs();
    assert!(
        logs.contains("Corrupt") && logs.contains("ChecksumMismatch"),
        "{logs}"
    );
    assert!(!logs.contains("listening on "), "{logs}");
}

#[tokio::test]
async fn sigterm_flushes_samples_below_threshold_in_none_mode() {
    let dir = TempDir::new().unwrap();
    let data = dir.path();
    let mut server = Server::spawn(data, 100, "none");
    let address = server.ready().await;
    server
        .write(address, json!([input("a", &[(1000, 7), (2000, 8)])]))
        .await;
    assert_eq!(data_segments(data), 0);
    server.shutdown().await;
    assert_eq!(data_segments(data), 1);

    let mut reopened = Server::spawn(data, 100, "none");
    let address = reopened.ready().await;
    reopened
        .history(
            address,
            json!([output("a", json!([[1.0, "7"], [2.0, "8"]]))]),
        )
        .await;
    assert_eq!(reopened.metric(address, "wal_recovered_samples").await, 0);
    reopened.shutdown().await;
}
