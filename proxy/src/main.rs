mod api;
mod batcher;
mod batching;
mod cli;
mod config;
mod metrics;
mod panic_hook;
mod proxy;
mod read_pool;
mod redact;
mod error;
mod filters;
mod guards;
mod historical;

use self::cli::Cli;
use anyhow::anyhow;
use clap::Parser;
use rome_obs::Otel;
use tokio::signal;


/// Blocking-thread cap for the runtime: tokio's default (512) with batching off,
/// and `max(512, pack_concurrency + 256)` with it on, so pack builds (blocking
/// pool) can never occupy every blocking thread and
/// starve pg reads, the in-process emulator and DNS.
fn max_blocking_threads(pack_concurrency: Option<usize>) -> usize {
    const TOKIO_DEFAULT: usize = 512;
    match pack_concurrency {
        Some(pc) => TOKIO_DEFAULT.max(pc.saturating_add(256)),
        None => TOKIO_DEFAULT,
    }
}

// The runtime is built by hand (not `#[tokio::main]`) because its blocking-thread
// cap depends on `batching.pack_concurrency`. The config is read first on a
// throwaway current-thread runtime that is dropped before the real one is built;
// everything else is tokio's default multi-thread runtime.
fn main() -> anyhow::Result<()> {
    // load any .env (before the config path is read from the environment)
    dotenv::dotenv().ok();

    let cli = Cli::parse();
    let config = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(cli.load_config())?;

    // `redact_panic_payloads`: replace the default panic hook (which prints the
    // panic payload) before the real runtime starts.
    if config.redact_panic_payloads {
        panic_hook::install();
    }

    let blocking = max_blocking_threads(config.batching.as_ref().map(|b| b.pack_concurrency));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(blocking)
        .build()?;
    runtime.block_on(run(config, blocking))
}

async fn run(config: config::ProxyConfig, blocking: usize) -> anyhow::Result<()> {
    // init the logger
    Otel::init_from_env("proxy").map_err(|e| anyhow!(e.to_string()))?;
    tracing::info!("tokio max_blocking_threads = {blocking}");

    let (_server, clock_jh, price_jh, metrics_jh) = config.init().await?;

    match (price_jh, metrics_jh) {
        (Some(price_jh), Some(metrics_jh)) => tokio::select! {
            res = clock_jh => anyhow::bail!("SolanaClockIndexer exited: {:?}", res),
            res = price_jh => anyhow::bail!("PriceManager exited: {:?}", res),
            res = metrics_jh => anyhow::bail!("MetricsServer exited: {:?}", res),
            _ = signal::ctrl_c() => anyhow::bail!("Shutdown proxy.."),
        },
        (Some(price_jh), None) => tokio::select! {
            res = clock_jh => anyhow::bail!("SolanaClockIndexer exited: {:?}", res),
            res = price_jh => anyhow::bail!("PriceManager exited: {:?}", res),
            _ = signal::ctrl_c() => anyhow::bail!("Shutdown proxy.."),
        },
        (None, Some(metrics_jh)) => tokio::select! {
            res = clock_jh => anyhow::bail!("SolanaClockIndexer exited: {:?}", res),
            res = metrics_jh => anyhow::bail!("MetricsServer exited: {:?}", res),
            _ = signal::ctrl_c() => anyhow::bail!("Shutdown proxy.."),
        },
        (None, None) => tokio::select! {
            res = clock_jh => anyhow::bail!("SolanaClockIndexer exited: {:?}", res),
            _ = signal::ctrl_c() => anyhow::bail!("Shutdown proxy.."),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::max_blocking_threads;

    #[test]
    fn blocking_cap_is_default_without_batching() {
        assert_eq!(max_blocking_threads(None), 512);
    }

    #[test]
    fn blocking_cap_follows_pack_concurrency() {
        assert_eq!(max_blocking_threads(Some(1)), 512);
        assert_eq!(max_blocking_threads(Some(256)), 512);
        assert_eq!(max_blocking_threads(Some(257)), 513);
        assert_eq!(max_blocking_threads(Some(512)), 768);
        assert_eq!(max_blocking_threads(Some(usize::MAX)), usize::MAX);
    }
}
