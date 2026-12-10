use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tsdb::storage::wal::{Durability, WalConfig};
use tsdb::{
    ApiConfig, DEFAULT_ENGINE_METRICS_INTERVAL, DEFAULT_MAX_BUFFER_SAMPLES,
    DEFAULT_QUERY_LOOKBACK_MS, Db, DbConfig, router, run_engine_metrics,
};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:9090")]
    listen: String,

    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,

    #[arg(long, default_value_t = DEFAULT_MAX_BUFFER_SAMPLES)]
    max_buffer_samples: NonZeroUsize,

    #[arg(long)]
    wal_dir: Option<PathBuf>,

    #[arg(long, default_value = "none", value_parser = parse_durability)]
    durability: Durability,

    /// Maximum age of a sample for plain metric selectors, e.g. 5m or 30s. Use 0 for exact timestamps.
    #[arg(
        long,
        value_parser = parse_whole_millis,
        default_value_t = humantime::Duration::from(Duration::from_millis(DEFAULT_QUERY_LOOKBACK_MS))
    )]
    query_lookback: humantime::Duration,

    /// Interval between stored engine snapshots, e.g. 10s. Use 0 to keep only live scrapes.
    #[arg(long, default_value_t = humantime::Duration::from(DEFAULT_ENGINE_METRICS_INTERVAL))]
    engine_metrics_interval: humantime::Duration,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let wal_dir = args.wal_dir.unwrap_or_else(|| args.data_dir.join("wal"));

    let db_config = DbConfig::builder(&args.data_dir)
        .wal_config(WalConfig::new(wal_dir))
        .max_buffer_samples(args.max_buffer_samples)
        .durability(args.durability)
        .build()?;
    let db = Arc::new(Db::open(db_config)?);
    let api_config = ApiConfig::builder()
        .query_lookback_ms(
            u64::try_from(args.query_lookback.as_millis()).expect("checked by parse_whole_millis"),
        )
        .build();
    let app = router(db.clone(), api_config);

    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!("listening on {}", args.listen);
    let (stop_metrics, shutdown_metrics) = tokio::sync::oneshot::channel();
    let sampler = tokio::spawn(run_engine_metrics(
        Arc::clone(&db),
        args.engine_metrics_interval.into(),
        shutdown_metrics,
    ));
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await;
    let _ = stop_metrics.send(());
    sampler.await?;
    served?;
    db.flush()?;
    Ok(())
}

fn parse_whole_millis(s: &str) -> Result<humantime::Duration, String> {
    let duration: humantime::Duration = s.parse().map_err(|e| format!("{e}"))?;
    if !duration.subsec_nanos().is_multiple_of(1_000_000)
        || u64::try_from(duration.as_millis()).is_err()
    {
        return Err("must be a whole number of milliseconds".into());
    }
    Ok(duration)
}

fn parse_durability(s: &str) -> Result<Durability, String> {
    match s {
        "none" => Ok(Durability::None),
        "written" => Ok(Durability::Written),
        _ => Err(format!(
            "unknown durability {s:?} (expected none or written)"
        )),
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .expect("install Ctrl-C handler");
}
