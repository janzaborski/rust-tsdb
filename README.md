# rust-tsdb

A time series database written in rust as an engineering thesis.

Example usage:

```sh
cargo run -- --data-dir ./data --max-buffer-samples 10000
```

## Demo: Grafana + TSDB

Requires Docker Engine and Docker Compose v2. Start from the repository root:

```sh
docker compose up --build
```

Open http://localhost:3000, log in with `admin` / `demo-admin`, and open
**Dashboards → TSDB PC Telemetry**. API: http://localhost:8080. Both ports bind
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

TSDB records a snapshot every 10 seconds using its ordinary ingestion path.
Engine write and query totals include the sampler and dashboard. The **Client
HTTP submissions** series shows samples submitted by HTTP writers independently.
The buffer threshold triggers a flush and can be exceeded during concurrent
writes. Process memory, CPU, and thread metrics are collected on Linux.

Use `--engine-metrics-interval-secs` to adjust the cadence, or set it to `0` to
disable stored snapshots. If a snapshot interval exceeds the query lookback,
increase `--query-lookback-ms` to avoid gaps between samples. Metric history shares the database's storage and has
no automatic expiration. External monitors can scrape the live endpoint at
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
Use `--query-lookback-ms` to set the maximum sample age in milliseconds.
For example, `cargo run -- --query-lookback-ms 5000` sets a five-second lookback.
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

