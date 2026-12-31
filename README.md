# rust-tsdb

A time series database written in Rust as an engineering thesis.

Example usage:

```sh
cargo run -- --data-dir ./data --buffer-flush-threshold-samples 10000
```

## Configuration

All settings are command-line flags. Run `cargo run -- --help` for the full list
with descriptions and defaults. Durations accept values such as `250ms`, `10s`,
or `5m`; sizes are given in bytes. Settings that must be positive reject `0`,
and disableable durations accept `none`.

The most commonly changed flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `127.0.0.1:9090` | Address and port to serve HTTP on |
| `--data-dir` | `./data` | Directory for data segments |
| `--retention` | disabled | Maximum age of samples visible to queries, e.g. `7d`; fully expired segments are deleted |
| `--wal-dir` | `<data-dir>/wal` | Directory for the write-ahead log |
| `--buffer-flush-threshold-samples` | `100000` | In-memory samples that trigger a flush to a data segment |
| `--segment-flush-interval` | `2h` | Longest time samples stay only in memory and the WAL; `none` flushes only when the buffer is full |
| `--segment-mmap-cache-size` | `1024` | Maximum number of memory-mapped data segments kept open in the read cache |
| `--durability` | `none` | What a write waits for before it is acknowledged: `none` or `written` |
| `--max-buffer-samples` | `400000` | Buffered samples above which writes get `503` with `Retry-After` until a flush catches up |
| `--query-lookback` | `5m` | Maximum age of a sample for plain metric selectors; `0` requires an exact timestamp match |
| `--engine-metrics-interval` | `10s` | Interval between stored engine snapshots; `none` disables them |
| `--query-threads` | half the CPUs, at least `1` | Worker threads that run queries, separate from those serving HTTP |
| `--max-queued-queries` | `64` | Queries that may wait for a query thread; more get `503` |
| `--query-queue-timeout` | `10s` | Longest a query may wait for a query thread; longer ones get `503`. `none` waits as long as the client does |
| `--query-timeout` | `none` | Longest a query may run once it has a thread; slower ones get `503` with `errorType: "timeout"`. `none` sets no limit |
| `--max-query-samples` | `50000000` | Samples one query may load, 16 bytes each; a larger query gets `422` |
| `--max-query-points` | `1000000` | Result points one query may return in its response; a larger query gets `422` |
| `--max-request-body-bytes` | `16777216` (16 MiB) | Largest request body on any endpoint, as received |
| `--max-decompressed-body-bytes` | `33554432` (32 MiB) | Largest remote-write body after snappy decompression |

Requests over either size limit are rejected with `413 Payload Too Large`. The
second limit is checked before decompressing, so an oversized body is never
expanded in memory.

With `--durability none`, a write is acknowledged once its record is in the
write-ahead log's memory buffer, so a process crash can lose the most recent
acknowledged writes. With `written`, it is acknowledged once the record has been
written to the log file, which survives a process crash; the file is synced to
disk every `--wal-sync-interval`, so a power loss can still lose the writes since
the last sync. The write-ahead log settings (segment size, flush and
sync intervals, buffer sizes, group commit) are listed under **WAL** in the
help output.

## Shutdown and failures

On Ctrl-C or `SIGTERM` the server stops accepting connections, cancels running
and waiting queries (they get `503`), finishes in-flight writes, and flushes all
buffered samples to a data segment before it exits.

If writing a data segment fails, the database stops serving: writes, queries
and `/readyz` return `503 Service Unavailable` until the process is restarted.
The samples that were buffered are not lost: the write-ahead log keeps them,
and the restart replays it. If writing or syncing the write-ahead log itself
fails, the process aborts immediately, and the restart recovers from what
reached the disk.

## Demo: Grafana + TSDB

Requires Docker Engine and Docker Compose v2. Start from the repository root:

```sh
docker compose up --build
```

Open <http://localhost:3000>, log in with `admin` / `demo-admin`, and open
**Dashboards → TSDB PC Telemetry**. API: <http://localhost:8080>. Both ports bind
only to loopback. Named volumes preserve data. Start the Windows collector below;
the dashboard starts empty and builds real history as measurements arrive.

To shut down containers:

```sh
docker compose down
docker compose down -v  # delete all stored samples and Grafana state
```

### Live Windows PC telemetry (Docker Desktop + WSL 2)

Run the collector on **Windows**, outside the containers, so the measurements
refer to the Windows PC rather than the Docker/WSL virtual machine. No extra
packages or administrator privileges are normally needed (PowerShell 5.1+).
From the repository root in WSL, use:

```sh
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(wslpath -w "$PWD/demo/telemetry/windows.ps1")"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(wslpath -w "$PWD/demo/telemetry/windows.ps1")" -IntervalSeconds 1
```

Options: `-IntervalSeconds 1`, `-Endpoint http://localhost:8080`,
`-ComputerLabel my-pc`, `-Once`, `-DryRun`. For example, append `-Once -DryRun`
to inspect one JSON batch without writing to the database. Windows localhost must
reach the published Docker Desktop port; test `http://localhost:8080/readyz` from
Windows if writes fail. The collector retries on the next interval.

The collector reads Windows CIM performance counters: total CPU busy percentage,
physical RAM usage, fixed-disk space, disk read/write bytes/s, and network
receive/send bytes/s per interface.

## TSDB engine metrics

Open **Dashboards → TSDB Engine Metrics** to see ingestion, RAM buffers, process
memory and CPU, queries, segments, and WAL activity. The dashboard starts
populating as soon as TSDB starts, and rate charts appear after the second
snapshot. In **Explore → TSDB**, search for metric names beginning with
`tsdb_engine_`. Leave this prefix for engine metrics when naming client series.

TSDB records a snapshot every 10 seconds by default, using its ordinary ingestion
path.
Engine write and query totals include the sampler and dashboard. The **Client
HTTP submissions** series shows samples submitted by HTTP writers independently.
The buffer threshold triggers a flush and can be exceeded during concurrent
writes. Process memory, CPU, and thread metrics are collected on Linux.

Use `--engine-metrics-interval` (for example `30s`) to adjust the cadence, or
set it to `none` to disable stored snapshots. If a snapshot interval exceeds the
query lookback, increase `--query-lookback` to avoid gaps between samples.
Metric history follows the database's retention setting. External monitors can scrape the live endpoint at
`http://localhost:8080/metrics` in Compose, including when snapshots are disabled.

## Grafana Queries

In Grafana Explore, select **TSDB**. Use the metric and label picker to browse
the stored catalog. Suggestions cover the full catalog regardless of the
selected time range. In **Code** mode, try these queries.

```promql
pc_cpu_usage_percent{source="windows"}
pc_memory_usage_percent{source="windows"}
pc_disk_usage_percent{volume="C:"}
avg_over_time(pc_cpu_usage_percent{source="windows"}[5m])
```

The server uses a five-minute lookback for plain metric selectors by default.
Use `--query-lookback` to set the maximum sample age, in whole milliseconds.
For example, `cargo run -- --query-lookback 5s` sets a five-second lookback.
Use `0` to require an exact timestamp match. Functions such as
`avg_over_time` use the window specified in the query.

## Development

```sh
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```

### Test coverage

To generate an HTML coverage report for unit and integration tests, install the
LLVM tools and `cargo-llvm-cov` once, then run the coverage command from the
repository root (in WSL):

```sh
rustup component add llvm-tools-preview
cargo install cargo-llvm-cov --locked
cargo llvm-cov --all-features --html
```

Open `target/llvm-cov/html/index.html` in a browser to see coverage by file and
highlighted source lines. Run `cargo llvm-cov --all-features` for a terminal summary.
